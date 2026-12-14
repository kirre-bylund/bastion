package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/kirre-bylund/bastion/internal/acp"
)

// connector is one node's link to bastion. It owns the cursor, the dm adapter
// and the redial loop; everything else is a frame.
type connector struct {
	cfg config
	dm  *dm

	// cursor is the last seq this connector delivered. It is persisted so a
	// restart resumes rather than replays, which is what 0004's hello.since is
	// for.
	cursor uint64
}

func newConnector(cfg config) *connector {
	c := &connector{
		cfg: cfg,
		dm:  newDM("", cfg.session),
	}
	c.loadCursor()
	return c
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
	c.cursor++
	f, err := acp.NewEventFrame(c.cursor, kind, obj)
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
	evCtx, stopEvents := context.WithCancel(ctx)
	defer stopEvents()
	go c.watchEvents(evCtx, ws)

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
		unit, err := c.dm.unit(ctx, pane)
		if err != nil {
			// The pane may have gone between the entry and the read. Report it
			// gone rather than inventing a state.
			if err := c.sendEvent(ctx, ws, acp.EventGone, acp.Gone{ID: pane}); err != nil {
				return err
			}
			continue
		}
		if err := c.sendEvent(ctx, ws, acp.EventUnit, unit); err != nil {
			return err
		}
	}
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
	c.cursor = n
}

// saveCursor persists the cursor. A failed write is logged, not fatal: the
// worst case is a snapshot on the next connect.
func (c *connector) saveCursor() {
	if err := os.MkdirAll(c.cfg.stateDir, 0o700); err != nil {
		log.Printf("bastion-connector: state dir: %v", err)
		return
	}
	raw := strconv.FormatUint(c.cursor, 10)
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
