package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/kirre-bylund/bastion/internal/acp"
)

// connector is one node's link to bastion. It owns the cursor, the dm adapter
// and the redial loop; everything else is a frame.
type connector struct {
	cfg config
	dm  *dm

	// mu guards cursor. The event lane and the read loop both touch it: the
	// lane advances it, and a replay from bastion moves it forward. Without the
	// lock the two race, and a lost update would make the next resume replay an
	// event bastion already has.
	mu sync.Mutex
	// cursor is the last seq this connector delivered. It is persisted so a
	// restart resumes rather than replays, which is what 0004's hello.since is
	// for.
	cursor uint64

	// sentAsks and sentMessages are what the last reconcile pass reported, so a
	// steady state costs no frames. They are guarded by mu because the event
	// lane is the only writer but a test may read them.
	sentAsks    map[string]string
	sentMessage map[uint64]struct{}
}

func newConnector(cfg config) *connector {
	c := &connector{
		cfg:         cfg,
		dm:          newDM("", cfg.session),
		sentAsks:    map[string]string{},
		sentMessage: map[uint64]struct{}{},
	}
	c.loadCursor()
	return c
}

// knownAsk reports whether a's current content was already reported. The
// content is compared, not just the id: an ask whose questions changed is a
// different decision and must be re-sent.
func (c *connector) knownAsk(a acp.Ask) bool {
	raw, err := json.Marshal(a)
	if err != nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	prev, ok := c.sentAsks[a.ID]
	return ok && prev == string(raw)
}

// rememberAsk records a as reported.
func (c *connector) rememberAsk(a acp.Ask) {
	raw, err := json.Marshal(a)
	if err != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sentAsks[a.ID] = string(raw)
}

// forgetAsk drops a from the reported set.
func (c *connector) forgetAsk(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.sentAsks, id)
}

// askSet returns the ids reported so far.
func (c *connector) askSet() map[string]struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]struct{}, len(c.sentAsks))
	for id := range c.sentAsks {
		out[id] = struct{}{}
	}
	return out
}

// knownMessage reports whether seq was already reported.
func (c *connector) knownMessage(seq uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.sentMessage[seq]
	return ok
}

// rememberMessage records seq as reported.
func (c *connector) rememberMessage(seq uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sentMessage[seq] = struct{}{}
}

// getCursor returns the current cursor.
func (c *connector) getCursor() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cursor
}

// setCursor moves the cursor forward to seq. It never moves backwards: a replay
// that arrives out of order must not rewind the resume point.
func (c *connector) setCursor(seq uint64) {
	c.mu.Lock()
	if seq > c.cursor {
		c.cursor = seq
	}
	c.mu.Unlock()
	c.saveCursor()
}

// run dials bastion and keeps the link up until ctx ends.
//
// A dropped connection changes nothing on this side: the session keeps running,
// the cursor is on disk, and the loop redials with backoff. That is 0003's
// optionality requirement, and it is why this loop never gives up.
func (c *connector) run(ctx context.Context) error {
	backoff := c.cfg.minBackoff
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := c.session(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			log.Printf("bastion-connector: %v; redialing in %s", err, backoff)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		// Grow the delay, but never past the cap, so a bastion that is down for
		// an hour is not hammered and a bastion that comes back is noticed
		// within the cap.
		backoff *= 2
		if backoff > c.cfg.maxBackoff {
			backoff = c.cfg.maxBackoff
		}
	}
}

// runOnce connects, completes the handshake, and returns. It is the walking
// skeleton: it proves the outbound model end to end without any event or
// command work.
//
// The snapshot is sent by handshake, and only when welcome asks for one. A
// resume therefore sends nothing, which is the point: bastion already holds the
// state and replays from the cursor.
//
// The close is graceful. CloseNow would drop the socket with the snapshot still
// in flight, and bastion would never apply it: the frame is written, not
// delivered.
func (c *connector) runOnce(ctx context.Context) error {
	ws, err := c.dial(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = ws.CloseNow() }()

	if err := c.handshake(ctx, ws); err != nil {
		return err
	}
	return ws.Close(websocket.StatusNormalClosure, "")
}

// session is one connection's whole life: dial, handshake, then serve until the
// socket drops.
func (c *connector) session(ctx context.Context) error {
	ws, err := c.dial(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = ws.CloseNow() }()

	if err := c.handshake(ctx, ws); err != nil {
		return err
	}

	// The read loop owns the socket from here. It answers pings, applies
	// commands and returns when the connection ends.
	return c.serve(ctx, ws)
}

// dial opens the WebSocket. The token rides the Authorization header, which is
// the one place 0004 puts it.
func (c *connector) dial(ctx context.Context) (*websocket.Conn, error) {
	url := strings.TrimSuffix(c.cfg.addr, "/") + "/connect"
	opts := &websocket.DialOptions{
		HTTPHeader: http.Header{
			"Authorization": []string{"Bearer " + c.cfg.token},
		},
	}
	ws, _, err := websocket.Dial(ctx, url, opts)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", url, err)
	}
	// A frame larger than this is a protocol error, not a big message: the
	// limit is announced in welcome.limits and this is the connector's own
	// guard against a bastion that ignores it.
	ws.SetReadLimit(16 << 20)
	return ws, nil
}

// handshake sends hello and reads welcome, then sends a snapshot if bastion
// asked for one.
//
// The order matters: welcome is the first frame bastion sends, and a snapshot
// is only sent when welcome asks. A resume sends no snapshot at all.
func (c *connector) handshake(ctx context.Context, ws *websocket.Conn) error {
	node := acp.Node{
		ID:    c.cfg.nodeID,
		Kind:  "dm",
		Label: c.cfg.nodeID,
		Host:  hostname(),
		Capabilities: []acp.Capability{
			acp.CapReport,
			acp.CapAnswer,
			acp.CapMessage,
			acp.CapFocus,
		},
	}
	var since *uint64
	if c.cursor > 0 {
		since = &c.cursor
	}
	if err := writeFrame(ctx, ws, acp.NewHelloFrame("acp/1", node, since)); err != nil {
		return fmt.Errorf("hello: %w", err)
	}

	f, err := readFrame(ctx, ws)
	if err != nil {
		return fmt.Errorf("welcome: %w", err)
	}
	if f.Type != acp.FrameWelcome {
		return fmt.Errorf("expected welcome, got %q", f.Type)
	}
	if f.Snapshot != nil && *f.Snapshot {
		return c.sendSnapshot(ctx, ws)
	}
	return nil
}

// sendSnapshot reports the session's whole state. It is the baseline a resume
// replays onto, so it is sent whenever bastion asks and never otherwise.
func (c *connector) sendSnapshot(ctx context.Context, ws *websocket.Conn) error {
	units, err := c.dm.units(ctx)
	if err != nil {
		return err
	}
	asks, err := c.dm.asks(ctx)
	if err != nil {
		return err
	}
	msgs, err := c.dm.messages(ctx)
	if err != nil {
		return err
	}
	seq := c.cursor
	if err := writeFrame(ctx, ws, acp.NewSnapshotFrame(units, asks, msgs, seq)); err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	return nil
}

// sendEvent reports one change and advances the cursor.
//
// The cursor moves when the frame is written, not when the ack arrives: a
// reconnect that happens between the two must resume from the event it already
// sent, or bastion would see it twice.
func (c *connector) sendEvent(ctx context.Context, ws *websocket.Conn, kind acp.EventKind, obj any) error {
	c.mu.Lock()
	c.cursor++
	seq := c.cursor
	c.mu.Unlock()

	f, err := acp.NewEventFrame(seq, kind, obj)
	if err != nil {
		return err
	}
	if err := writeFrame(ctx, ws, f); err != nil {
		return err
	}
	c.saveCursor()
	return nil
}

// serve reads frames until the connection ends.
//
// Every frame bastion sends is answered here: a ping gets a pong, a command gets
// a result, an ack advances nothing (the cursor moved when the event was sent).
func (c *connector) serve(ctx context.Context, ws *websocket.Conn) error {
	// The event lane runs beside the read loop: dm's message log is the event
	// bus, and a subscription is how a change reaches bastion without polling.
	//
	// The lane is joined before this returns. A watcher still running after the
	// socket is gone would keep advancing the cursor while the next session
	// reads it, which is a data race and competing writes to the same file.
	evCtx, stopEvents := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.watchEvents(evCtx, ws)
	}()
	defer func() {
		stopEvents()
		<-done
	}()

	for {
		f, err := readFrame(ctx, ws)
		if err != nil {
			return err
		}
		switch f.Type {
		case acp.FramePing:
			if err := writeFrame(ctx, ws, acp.NewPongFrame(f.Nonce)); err != nil {
				return err
			}
		case acp.FrameCommand:
			c.handleCommand(ctx, ws, f)
		case acp.FrameEvent:
			// A resume replays the events after hello.since. They are already
			// applied on bastion's side, so the only thing to do is move the
			// cursor past them: leaving it behind would make every reconnect
			// replay the same events and never make progress.
			c.setCursor(f.SeqValue())
		case acp.FrameAck:
			// The cursor already moved when the event was written; an ack is
			// confirmation, not a new position.
		case acp.FrameWelcome:
			// A second welcome is a protocol error, but refusing it would drop
			// a connection that is otherwise fine. Ignore it.
		default:
			return fmt.Errorf("unexpected frame %q from bastion", f.Type)
		}
	}
}

// watchEvents streams dm's notify entries and reports each as an ACP event.
//
// The subscription is the plugin contract's own event bus: `dm msg sub` redials
// when the connection drops, so this loop only has to read. A pane's state
// change arrives as a unit event; the unit is re-read rather than reconstructed
// from the entry, because the entry carries the state word and the unit carries
// everything else.
func (c *connector) watchEvents(ctx context.Context, ws *websocket.Conn) {
	for ctx.Err() == nil {
		if err := c.streamEvents(ctx, ws); err != nil && ctx.Err() == nil {
			log.Printf("bastion-connector: event stream: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// streamEvents runs one `dm msg sub` and reports what it prints.
//
// A notify entry says a pane changed, not what it changed to, so the pane is
// re-read. Asks and messages are reconciled on the same tick: dm's notify lane
// carries pane changes only, so without this a new ask would stay invisible and
// an answered one would stay open for as long as the connection lived.
func (c *connector) streamEvents(ctx context.Context, ws *websocket.Conn) error {
	cmd := c.dm.subCommand(ctx, "notify/")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()

	dec := json.NewDecoder(stdout)
	for {
		var entry struct {
			Key   string `json:"key"`
			State string `json:"state"`
			Msg   string `json:"msg"`
		}
		if err := dec.Decode(&entry); err != nil {
			return err
		}
		// The key is notify/<pane>; the pane is the unit that changed.
		pane := strings.TrimPrefix(entry.Key, "notify/")
		if pane == "" || pane == entry.Key {
			continue
		}
		if err := c.reportPane(ctx, ws, pane); err != nil {
			return err
		}
		if err := c.reconcile(ctx, ws); err != nil {
			return err
		}
	}
}

// reportPane re-reads one pane and reports it.
//
// A pane that is genuinely gone is reported gone. A pane that could not be read
// is not: a transient CLI failure would otherwise delete a live pane from
// bastion, and nothing would restore it until the next notification.
func (c *connector) reportPane(ctx context.Context, ws *websocket.Conn, pane string) error {
	unit, err := c.dm.unit(ctx, pane)
	if err != nil {
		if errors.Is(err, errNoPane) {
			return c.sendEvent(ctx, ws, acp.EventGone, acp.Gone{ID: pane})
		}
		log.Printf("bastion-connector: read pane %s: %v", pane, err)
		return nil
	}
	return c.sendEvent(ctx, ws, acp.EventUnit, unit)
}

// reconcile reports asks and messages that changed since the last pass.
//
// Both are compared against what was last sent, so a steady state costs no
// frames. An ask that disappeared is reported gone, which is how an answered
// ask leaves bastion's view.
func (c *connector) reconcile(ctx context.Context, ws *websocket.Conn) error {
	asks, err := c.dm.asks(ctx)
	if err != nil {
		log.Printf("bastion-connector: read asks: %v", err)
		return nil
	}
	seenAsks := make(map[string]struct{}, len(asks))
	for _, a := range asks {
		seenAsks[a.ID] = struct{}{}
		if c.knownAsk(a) {
			continue
		}
		if err := c.sendEvent(ctx, ws, acp.EventAsk, a); err != nil {
			return err
		}
		c.rememberAsk(a)
	}
	for id := range c.askSet() {
		if _, ok := seenAsks[id]; ok {
			continue
		}
		if err := c.sendEvent(ctx, ws, acp.EventGone, acp.Gone{ID: id}); err != nil {
			return err
		}
		c.forgetAsk(id)
	}

	msgs, err := c.dm.messages(ctx)
	if err != nil {
		log.Printf("bastion-connector: read messages: %v", err)
		return nil
	}
	for _, m := range msgs {
		if c.knownMessage(m.Seq) {
			continue
		}
		if err := c.sendEvent(ctx, ws, acp.EventMessage, m); err != nil {
			return err
		}
		c.rememberMessage(m.Seq)
	}
	return nil
}

// handleCommand runs one instruction and reports the outcome.
//
// A command the connector did not declare is refused with a correlated result,
// which is what 0004 requires: the caller must be able to match the refusal to
// the command it sent.
func (c *connector) handleCommand(ctx context.Context, ws *websocket.Conn, f acp.Frame) {
	cmd := acp.Command{ID: f.ID, Action: f.Action, Target: f.Target, Args: f.Args}
	err := c.applyCommand(ctx, cmd)
	if err != nil {
		log.Printf("bastion-connector: command %s %s: %v", cmd.ID, cmd.Action, err)
		_ = writeFrame(ctx, ws, acp.NewResultFrame(cmd.ID, false, err.Error()))
		return
	}
	_ = writeFrame(ctx, ws, acp.NewResultFrame(cmd.ID, true, ""))
}

// applyCommand maps one ACP action onto a dm CLI call.
//
// This is the second half of the adapter table in 0004 §The dm adapter. Each
// action is one command; there is no dm library to call.
func (c *connector) applyCommand(ctx context.Context, cmd acp.Command) error {
	switch cmd.Action {
	case acp.ActionAnswer:
		return c.answer(ctx, cmd)
	case acp.ActionMessage:
		return c.message(ctx, cmd)
	case acp.ActionFocus:
		return c.focus(ctx, cmd)
	case acp.ActionSpawn:
		// Declared by the protocol, not implemented here: 0004 leaves the
		// spawn spec open, and a connector that guesses it would be wrong.
		return fmt.Errorf("spawn is not implemented by this connector")
	default:
		return fmt.Errorf("unknown action %q", cmd.Action)
	}
}

// answerArgs is the body of an answer command.
type answerArgs struct {
	Items []struct {
		QuestionIndex int   `json:"questionIndex"`
		OptionIndexes []int `json:"optionIndexes"`
	} `json:"items"`
	Note string `json:"note,omitempty"`
}

// answer answers an ask through the dm CLI.
func (c *connector) answer(ctx context.Context, cmd acp.Command) error {
	var args answerArgs
	if len(cmd.Args) > 0 {
		if err := json.Unmarshal(cmd.Args, &args); err != nil {
			return fmt.Errorf("answer args: %w", err)
		}
	}
	body, err := json.Marshal(args)
	if err != nil {
		return err
	}
	_, err = c.dm.runStdin(ctx, body, "ask", "answer", cmd.Target)
	return err
}

// messageArgs is the body of a message command.
type messageArgs struct {
	State string `json:"state"`
	Body  string `json:"body"`
}

// message posts to the box through the dm CLI.
func (c *connector) message(ctx context.Context, cmd acp.Command) error {
	var args messageArgs
	if len(cmd.Args) > 0 {
		if err := json.Unmarshal(cmd.Args, &args); err != nil {
			return fmt.Errorf("message args: %w", err)
		}
	}
	argv := []string{"msg", "post", "--key", cmd.Target, "--msg", args.Body}
	if args.State != "" {
		argv = append(argv, "--state", args.State)
	}
	_, err := c.dm.run(ctx, argv...)
	return err
}

// focus moves the session's focus to a pane.
func (c *connector) focus(ctx context.Context, cmd acp.Command) error {
	_, err := c.dm.run(ctx, "focus", cmd.Target)
	return err
}

// cursorPath is where the resume cursor lives. It is the plugin's own state
// directory, which dm creates and never touches.
func (c *connector) cursorPath() string {
	return filepath.Join(c.cfg.stateDir, "cursor")
}

// loadCursor reads the persisted cursor. A missing or unreadable file is zero,
// which asks bastion for a snapshot: the safe answer, because a wrong cursor
// would replay onto state this connector does not have.
func (c *connector) loadCursor() {
	raw, err := os.ReadFile(c.cursorPath())
	if err != nil {
		return
	}
	n, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return
	}
	c.mu.Lock()
	c.cursor = n
	c.mu.Unlock()
}

// saveCursor persists the cursor. A failed write is logged, not fatal: the
// worst case is a snapshot on the next connect.
func (c *connector) saveCursor() {
	if err := os.MkdirAll(c.cfg.stateDir, 0o700); err != nil {
		log.Printf("bastion-connector: state dir: %v", err)
		return
	}
	raw := strconv.FormatUint(c.getCursor(), 10)
	if err := os.WriteFile(c.cursorPath(), []byte(raw), 0o600); err != nil {
		log.Printf("bastion-connector: save cursor: %v", err)
	}
}

// writeFrame sends one frame.
func writeFrame(ctx context.Context, ws *websocket.Conn, f acp.Frame) error {
	raw, err := json.Marshal(f)
	if err != nil {
		return err
	}
	return ws.Write(ctx, websocket.MessageText, raw)
}

// readFrame reads one frame.
func readFrame(ctx context.Context, ws *websocket.Conn) (acp.Frame, error) {
	_, raw, err := ws.Read(ctx)
	if err != nil {
		return acp.Frame{}, err
	}
	var f acp.Frame
	if err := json.Unmarshal(raw, &f); err != nil {
		return acp.Frame{}, fmt.Errorf("decode frame: %w", err)
	}
	return f, nil
}

// hostname is the node's host, or empty when it cannot be read.
func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return ""
	}
	return h
}
