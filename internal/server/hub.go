package server

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/kirre-bylund/bastion/internal/acp"
)

// Config tunes the control plane. The zero value is usable; DefaultConfig
// supplies the values 0004 names.
type Config struct {
	// PingInterval is how often bastion pings a connector. 0004 says 30s.
	PingInterval time.Duration
	// ReplayWindow is how many events bastion holds per node for resume.
	ReplayWindow int
	// MaxFrameBytes is the largest frame bastion will read.
	MaxFrameBytes int64
	// Now is the clock, for tests.
	Now func() time.Time
}

// DefaultConfig returns the values 0004 specifies.
func DefaultConfig() Config {
	return Config{
		PingInterval:  30 * time.Second,
		ReplayWindow:  512,
		MaxFrameBytes: 1 << 20,
		Now:           time.Now,
	}
}

func (c Config) withDefaults() Config {
	d := DefaultConfig()
	if c.PingInterval <= 0 {
		c.PingInterval = d.PingInterval
	}
	if c.ReplayWindow <= 0 {
		c.ReplayWindow = d.ReplayWindow
	}
	if c.MaxFrameBytes <= 0 {
		c.MaxFrameBytes = d.MaxFrameBytes
	}
	if c.Now == nil {
		c.Now = d.Now
	}
	return c
}

// UnitView is a unit as bastion shows it. When the node is stale the status is
// unknown: a silent connector is a cue to look, not a verdict, so a unit is
// never shown as working on the strength of a dead connection.
type UnitView struct {
	acp.Unit
	Unknown bool
}

// Hub is the control plane: one state per node, one connection per node.
//
// It never branches on node.Kind. Kind is free text for the human and for
// routing rules; the adapter boundary lives in the connector.
type Hub struct {
	cfg    Config
	tokens *TokenStore

	mu    sync.Mutex
	nodes map[string]*nodeState
}

// New returns a hub with the given config.
func New(cfg Config) *Hub {
	return &Hub{
		cfg:    cfg.withDefaults(),
		tokens: NewTokenStore(),
		nodes:  map[string]*nodeState{},
	}
}

// Tokens returns the hub's token store.
func (h *Hub) Tokens() *TokenStore { return h.tokens }

// nodeState is everything bastion holds about one node.
type nodeState struct {
	mu sync.Mutex

	node     acp.Node
	units    map[string]acp.Unit
	asks     map[string]acp.Ask
	messages []acp.Message
	seq      uint64

	// log holds the events after the oldest seq bastion can still replay.
	log []acp.Frame

	// synced is true once bastion has a baseline for the node: a snapshot it
	// received. Without a baseline there is nothing to resume onto, so a
	// reconnect must ask for a snapshot even when the cursor looks held.
	synced bool

	conn   *conn
	stale  bool
	missed int

	// replayed is the seqs bastion replayed on the last resume, for tests and
	// for the view.
	replayed []uint64

	pending map[string]chan acp.Frame
}

func (h *Hub) node(id string) *nodeState {
	h.mu.Lock()
	defer h.mu.Unlock()
	n, ok := h.nodes[id]
	if !ok {
		n = &nodeState{
			units:   map[string]acp.Unit{},
			asks:    map[string]acp.Ask{},
			pending: map[string]chan acp.Frame{},
		}
		h.nodes[id] = n
	}
	return n
}

// Node returns the node's last reported identity.
func (h *Hub) Node(id string) (acp.Node, bool) {
	h.mu.Lock()
	n, ok := h.nodes[id]
	h.mu.Unlock()
	if !ok {
		return acp.Node{}, false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.node, true
}

// Stale reports whether the node has missed two pings.
func (h *Hub) Stale(id string) bool {
	h.mu.Lock()
	n, ok := h.nodes[id]
	h.mu.Unlock()
	if !ok {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stale
}

// Units returns the node's units as the view shows them.
func (h *Hub) Units(id string) []UnitView {
	h.mu.Lock()
	n, ok := h.nodes[id]
	h.mu.Unlock()
	if !ok {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]UnitView, 0, len(n.units))
	for _, u := range n.units {
		v := UnitView{Unit: u}
		if n.stale {
			v.Unknown = true
			v.Status = ""
		}
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Asks returns the node's open asks.
func (h *Hub) Asks(id string) []acp.Ask {
	h.mu.Lock()
	n, ok := h.nodes[id]
	h.mu.Unlock()
	if !ok {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]acp.Ask, 0, len(n.asks))
	for _, a := range n.asks {
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Messages returns the node's messages, oldest first.
func (h *Hub) Messages(id string) []acp.Message {
	h.mu.Lock()
	n, ok := h.nodes[id]
	h.mu.Unlock()
	if !ok {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]acp.Message(nil), n.messages...)
}

// Seq returns the node's last delivered seq.
func (h *Hub) Seq(id string) uint64 {
	h.mu.Lock()
	n, ok := h.nodes[id]
	h.mu.Unlock()
	if !ok {
		return 0
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.seq
}

// Replayed returns the seqs replayed on the node's last resume.
func (h *Hub) Replayed(id string) []uint64 {
	h.mu.Lock()
	n, ok := h.nodes[id]
	h.mu.Unlock()
	if !ok {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]uint64(nil), n.replayed...)
}

// Connected reports whether the node has a live connection.
func (h *Hub) Connected(id string) bool {
	h.mu.Lock()
	n, ok := h.nodes[id]
	h.mu.Unlock()
	if !ok {
		return false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.conn != nil
}

// held reports whether bastion can replay everything after cursor. If it can,
// a reconnect needs no snapshot.
func (n *nodeState) held(cursor uint64) bool {
	if !n.synced {
		// No baseline: bastion has never seen this node's full state, so a
		// replay would be a partial view pretending to be complete.
		return false
	}
	if cursor > n.seq {
		// The connector claims to have delivered more than bastion saw. There is
		// a gap bastion cannot fill from its log.
		return false
	}
	if len(n.log) == 0 {
		return cursor == n.seq
	}
	oldest := n.log[0].SeqValue()
	if oldest == 0 {
		return cursor == n.seq
	}
	return cursor >= oldest-1
}

// resume prepares the node for a reconnect at cursor. It returns the events
// bastion replays and whether a snapshot is needed.
func (n *nodeState) resume(cursor *uint64) (replay []acp.Frame, needSnapshot bool) {
	n.replayed = nil
	if cursor == nil {
		return nil, true
	}
	if !n.held(*cursor) {
		return nil, true
	}
	for _, f := range n.log {
		if f.SeqValue() > *cursor {
			replay = append(replay, f)
			n.replayed = append(n.replayed, f.SeqValue())
		}
	}
	return replay, false
}

// applySnapshot replaces the node's state with a full snapshot. The replay log
// is dropped: the snapshot supersedes it, so a cursor before the snapshot's seq
// can no longer be resumed and must ask for a snapshot again.
//
// A snapshot older than the cursor is rejected rather than applied. Accepting
// one would leave the state of an earlier seq while still advertising the later
// cursor as a resumable baseline — a resume from it would then be a lie.
//
// The one exception is the snapshot bastion itself asked for in welcome: the
// connector is re-establishing a baseline, so its seq may be behind and the
// cursor moves with the state rather than advertising a seq it no longer
// matches. The exception covers only that first snapshot.
func (n *nodeState) applySnapshot(f acp.Frame, c *conn) error {
	if f.Seq == nil {
		return fmt.Errorf("server: snapshot without seq")
	}
	if *f.Seq < n.seq && !c.resetBaseline {
		return fmt.Errorf("server: snapshot seq %d is behind the cursor %d", *f.Seq, n.seq)
	}
	c.resetBaseline = false
	n.units = make(map[string]acp.Unit, len(f.Units))
	for _, u := range f.Units {
		n.units[u.ID] = u
	}
	n.asks = make(map[string]acp.Ask, len(f.Asks))
	for _, a := range f.Asks {
		n.asks[a.ID] = a
	}
	n.messages = append([]acp.Message(nil), f.Messages...)
	sort.Slice(n.messages, func(i, j int) bool { return n.messages[i].Seq < n.messages[j].Seq })
	n.seq = *f.Seq
	n.log = nil
	n.synced = true
	return nil
}

// applyEvent folds one event into the node's state and appends it to the replay
// log.
//
// Ingestion is idempotent: a seq at or below the cursor was already delivered,
// so it changes nothing and is not logged again. Taking the max alone was not
// enough — a retried seq 1 after seq 2 would have restored the older state while
// the cursor stayed at 2. The caller may still acknowledge the retry.
func (n *nodeState) applyEvent(f acp.Frame, window int) error {
	if f.Seq == nil {
		return fmt.Errorf("server: event without seq")
	}
	if *f.Seq <= n.seq {
		return nil
	}
	obj, err := f.DecodeObject()
	if err != nil {
		return err
	}
	switch v := obj.(type) {
	case acp.Unit:
		n.units[v.ID] = v
	case acp.Ask:
		n.asks[v.ID] = v
	case acp.Message:
		n.appendMessage(v)
	case acp.Gone:
		delete(n.units, v.ID)
		delete(n.asks, v.ID)
	}
	n.seq = *f.Seq
	n.log = append(n.log, f)
	if len(n.log) > window {
		n.log = append([]acp.Frame(nil), n.log[len(n.log)-window:]...)
	}
	return nil
}

func (n *nodeState) appendMessage(m acp.Message) {
	for i := range n.messages {
		if n.messages[i].Seq == m.Seq {
			n.messages[i] = m
			return
		}
	}
	n.messages = append(n.messages, m)
	sort.Slice(n.messages, func(i, j int) bool { return n.messages[i].Seq < n.messages[j].Seq })
}

// SendCommand dispatches a command to a node.
//
// The capability guard is here, not in the connector: a command the connector
// did not declare is refused before it reaches the wire, with a correlated
// refusal result and an error naming the capability. The connector refuses it
// too, as a second guard.
func (h *Hub) SendCommand(ctx context.Context, nodeID string, cmd acp.Command) (acp.Frame, error) {
	frame := acp.NewCommandFrame(cmd)
	// A command ACP itself rejects would reach the wire and then have its
	// result rejected by handleFrame, leaving this caller to wait until its
	// context expires. Refuse it here instead.
	if err := frame.Validate(); err != nil {
		return acp.NewResultFrame(cmd.ID, false, err.Error()), err
	}

	capability, err := cmd.Action.Capability()
	if err != nil {
		return acp.NewResultFrame(cmd.ID, false, err.Error()), err
	}

	h.mu.Lock()
	n, ok := h.nodes[nodeID]
	h.mu.Unlock()
	if !ok {
		return acp.NewResultFrame(cmd.ID, false, fmt.Sprintf("unknown node %q", nodeID)),
			fmt.Errorf("server: unknown node %q", nodeID)
	}

	n.mu.Lock()
	if !n.node.HasCapability(capability) {
		n.mu.Unlock()
		// The command exists, so the refusal must carry its id. Returning an
		// empty frame would leave the caller waiting for a result that never
		// correlates to anything.
		errText := fmt.Sprintf("node %q did not declare capability %q", nodeID, capability)
		return acp.NewResultFrame(cmd.ID, false, errText),
			fmt.Errorf("server: %s", errText)
	}
	c := n.conn
	if c == nil {
		n.mu.Unlock()
		return acp.NewResultFrame(cmd.ID, false, fmt.Sprintf("node %q is not connected", nodeID)),
			fmt.Errorf("server: node %q is not connected", nodeID)
	}
	if _, busy := n.pending[cmd.ID]; busy {
		n.mu.Unlock()
		// Two callers with one id would share a result channel and each other's
		// deferred delete: one reply could complete the wrong caller, and
		// either delete could remove the other's entry.
		errText := fmt.Sprintf("command %q is already pending on %q", cmd.ID, nodeID)
		return acp.NewResultFrame(cmd.ID, false, errText), fmt.Errorf("server: %s", errText)
	}
	ch := make(chan acp.Frame, 1)
	n.pending[cmd.ID] = ch
	n.mu.Unlock()

	defer func() {
		n.mu.Lock()
		// Only remove our own entry: a replacement command must never have its
		// pending entry deleted by this one's deferred cleanup.
		if n.pending[cmd.ID] == ch {
			delete(n.pending, cmd.ID)
		}
		n.mu.Unlock()
	}()

	// Welcome must be the first server frame. The connection is installed
	// before its startup frames are written, so wait for readiness rather than
	// letting a command overtake the handshake.
	if err := c.waitReady(ctx); err != nil {
		return acp.NewResultFrame(cmd.ID, false, err.Error()),
			fmt.Errorf("server: send command to %q: %w", nodeID, err)
	}

	if err := c.write(ctx, frame); err != nil {
		return acp.NewResultFrame(cmd.ID, false, err.Error()),
			fmt.Errorf("server: send command to %q: %w", nodeID, err)
	}

	select {
	case result := <-ch:
		return result, nil
	case <-c.done:
		// The connection that carries this command is gone, so its result can
		// never arrive. Fail the waiter instead of stranding it.
		errText := fmt.Sprintf("connection to %q closed before command %q returned", nodeID, cmd.ID)
		return acp.NewResultFrame(cmd.ID, false, errText), fmt.Errorf("server: %s", errText)
	case <-ctx.Done():
		return acp.NewResultFrame(cmd.ID, false, ctx.Err().Error()),
			fmt.Errorf("server: command %q to %q: %w", cmd.ID, nodeID, ctx.Err())
	}
}

// resolveResult hands a connector's result to whoever is waiting for it. A
// result from a retired connection is dropped: it answers a command the live
// session may have re-issued under the same id.
func (n *nodeState) resolveResult(f acp.Frame, c *conn) error {
	n.mu.Lock()
	if n.conn != c {
		n.mu.Unlock()
		return errNotOwner
	}
	ch, ok := n.pending[f.ID]
	n.mu.Unlock()
	if !ok {
		return nil
	}
	select {
	case ch <- f:
	default:
	}
	return nil
}
