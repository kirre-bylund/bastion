package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/kirre-bylund/bastion/internal/acp"
)

// errConnClosed reports a connection that ended before the operation could
// complete. It is distinct from a refusal, so a caller can tell "the node went
// away" from "the node said no".
var errConnClosed = errors.New("server: connection closed")

// errNotOwner reports a frame from a connection that is no longer the node's
// live one. A replacement has installed itself, so the old socket may read
// frames but may not touch the node.
var errNotOwner = errors.New("server: connection is no longer the node's live connection")

// Handler returns the HTTP handler for the control plane. It serves one
// WebSocket per connector at /connect.
func (h *Hub) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/connect", h.handleConnect)
	return mux
}

// conn is one live connector connection.
type conn struct {
	ws     *websocket.Conn
	ctx    context.Context
	cancel context.CancelFunc

	// writeToken is a one-slot semaphore standing in for a mutex. Unlike a
	// mutex, acquiring it can be raced against ctx and done, so a caller whose
	// deadline expires is not stuck behind a connector that stopped reading.
	writeToken chan struct{}

	// ready is closed once the startup frames are on the wire. A connection is
	// not dispatchable before that: welcome must be the first frame bastion
	// sends, and a command that overtook it would break the handshake.
	ready chan struct{}

	// done is closed when the connection closes, from either side. Waiters
	// observe it so a dead connection cannot strand them.
	done chan struct{}

	// resetBaseline is true when bastion asked for a snapshot in welcome: that
	// snapshot is a fresh baseline, so its seq may legitimately be behind the
	// cursor. It is consumed by that first snapshot so a mid-session regression
	// is still rejected.
	resetBaseline bool

	closeOnce sync.Once
}

func newConn(ctx context.Context, cancel context.CancelFunc, ws *websocket.Conn) *conn {
	return &conn{
		ws:         ws,
		ctx:        ctx,
		cancel:     cancel,
		writeToken: make(chan struct{}, 1),
		ready:      make(chan struct{}),
		done:       make(chan struct{}),
	}
}

// write sends one frame. Serialization is context-aware at both ends: a caller
// waiting for the wire and a write blocked on the socket are both bounded by
// ctx and by the connection's lifetime.
func (c *conn) write(ctx context.Context, f acp.Frame) error {
	raw, err := json.Marshal(f)
	if err != nil {
		return fmt.Errorf("server: marshal frame: %w", err)
	}

	select {
	case c.writeToken <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return errConnClosed
	}
	defer func() { <-c.writeToken }()

	wctx, wcancel := context.WithCancel(ctx)
	defer wcancel()
	// Closing the connection must unblock a write parked on a peer that stopped
	// reading, whatever context the caller supplied.
	stop := context.AfterFunc(c.ctx, wcancel)
	defer stop()

	return c.ws.Write(wctx, websocket.MessageText, raw)
}

// markReady publishes the connection as dispatchable. It is called once, after
// welcome and any replay are written.
func (c *conn) markReady() { close(c.ready) }

// waitReady blocks until the startup frames are written. A caller racing the
// handshake waits; a caller whose handshake dies gets errConnClosed rather than
// waiting forever.
func (c *conn) waitReady(ctx context.Context) error {
	select {
	case <-c.ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return errConnClosed
	}
}

func (c *conn) close() {
	c.closeOnce.Do(func() {
		// Cancel first: it unblocks any write in flight, so close cannot wait on
		// a peer that stopped reading.
		c.cancel()
		close(c.done)
		_ = c.ws.Close(websocket.StatusNormalClosure, "")
	})
}

// bearerToken returns the token from the Authorization header.
func bearerToken(r *http.Request) (string, bool) {
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return "", false
	}
	return token, true
}

func (h *Hub) handleConnect(w http.ResponseWriter, r *http.Request) {
	// Pick up a token minted or revoked by another invocation before deciding.
	// The serving process holds the store in memory, so without this a revoked
	// token would still open connections and a new one would be refused until a
	// restart.
	if h.tokenPath != "" {
		if err := h.tokens.Reload(h.tokenPath); err != nil {
			log.Printf("server: reload tokens: %v", err)
		}
	}

	token, ok := bearerToken(r)
	if !ok {
		http.Error(w, "missing bearer token", http.StatusUnauthorized)
		return
	}
	nodeID, ok := h.tokens.Node(token)
	if !ok {
		http.Error(w, "unknown token", http.StatusUnauthorized)
		return
	}

	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	ws.SetReadLimit(h.cfg.MaxFrameBytes)
	ctx, cancel := context.WithCancel(r.Context())
	c := newConn(ctx, cancel, ws)
	defer c.close()
	defer cancel()

	// The first frame must be hello. Anything else is a protocol error.
	//
	// The read is bounded by the startup timeout: a connector that upgrades and
	// then stalls would otherwise hold its socket and handler forever. The
	// heartbeat has not started and the connection is not yet registered, so no
	// other connection for the node could retire it.
	hctx, hcancel := context.WithTimeout(ctx, h.cfg.StartupTimeout)
	hello, err := readFrame(hctx, ws)
	hcancel()
	if err != nil {
		return
	}
	if hello.Type != acp.FrameHello {
		_ = c.write(ctx, acp.NewResultFrame("", false, fmt.Sprintf("expected hello, got %q", hello.Type)))
		return
	}
	if err := hello.Validate(); err != nil {
		_ = c.write(ctx, acp.NewResultFrame("", false, err.Error()))
		return
	}
	if hello.Node.ID != nodeID {
		_ = c.write(ctx, acp.NewResultFrame("", false,
			fmt.Sprintf("token is for node %q, hello names %q", nodeID, hello.Node.ID)))
		return
	}

	major, err := acp.ParseVersion(hello.Protocol)
	if err != nil {
		_ = c.write(ctx, acp.NewResultFrame("", false, err.Error()))
		return
	}
	if major != acp.Major {
		// Refuse, and name the version we saw.
		_ = c.write(ctx, acp.NewResultFrame("", false,
			fmt.Sprintf("unsupported protocol %q: this bastion speaks acp/%d", hello.Protocol, acp.Major)))
		return
	}

	n := h.node(nodeID)
	n.mu.Lock()
	old := n.conn
	n.node = *hello.Node
	n.stale = false
	n.missed = 0
	n.outstanding = map[uint64]struct{}{}
	replay, needSnapshot := n.resume(hello.Since)
	// The connection is installed but not ready: SendCommand waits for the
	// startup frames rather than racing them onto the wire. A snapshot bastion
	// asked for is a new baseline even when its seq is behind the cursor.
	c.resetBaseline = needSnapshot
	// Synchronization is tracked apart from liveness. A reconnect that needs a
	// snapshot has no baseline for the session it is now talking to, so the
	// cached units stay unknown until that snapshot arrives. Clearing stale
	// alone would republish the previous connection's working units as known.
	n.awaitingBaseline = needSnapshot
	if needSnapshot {
		// Asking for a baseline invalidates resumability. If this connection
		// drops before supplying it, the old baseline is no longer one bastion
		// can vouch for: a later reconnect with a cursor in the old replay
		// window must not be accepted as a resume, or it would clear
		// awaitingBaseline and expose cached units the requested snapshot never
		// confirmed. applySnapshot restores it.
		n.synced = false
	}
	n.conn = c
	n.mu.Unlock()

	// A node has one connector. A second connection replaces the first, and the
	// first is closed so its ping loop stops counting against the node.
	if old != nil && old != c {
		old.close()
	}

	limits := acp.Limits{
		MaxFrameBytes:  h.cfg.MaxFrameBytes,
		PingIntervalMS: int(h.cfg.PingInterval / time.Millisecond),
		ReplayWindow:   h.cfg.ReplayWindow,
	}

	// The welcome and replay writes are bounded. A peer that stops reading a
	// large replay would otherwise park here forever, after stale was cleared
	// and before the heartbeat starts, leaving cached units looking known with
	// nothing watching the socket.
	sctx, scancel := context.WithTimeout(ctx, h.cfg.StartupTimeout)
	defer scancel()

	if err := c.write(sctx, acp.NewWelcomeFrame(nodeID, h.cfg.Now(), limits, needSnapshot)); err != nil {
		h.disconnect(nodeID, c)
		return
	}

	// Resume replays from the cursor and asks for no snapshot. A fresh connect
	// asks for one.
	for _, f := range replay {
		if err := c.write(sctx, f); err != nil {
			h.disconnect(nodeID, c)
			return
		}
	}
	c.markReady()

	go h.pingLoop(ctx, nodeID, n, c)
	h.readLoop(ctx, nodeID, n, c)
	h.disconnect(nodeID, c)
}

func (h *Hub) disconnect(nodeID string, c *conn) {
	h.mu.Lock()
	n, ok := h.nodes[nodeID]
	h.mu.Unlock()
	if ok {
		n.mu.Lock()
		if n.conn == c {
			n.conn = nil
			// The socket dropped without two missed pings to lean on. Without
			// this the cached units would stay known and working forever, which
			// is exactly the lie 0004's stale rule exists to prevent.
			n.stale = true
		}
		n.mu.Unlock()
	}
	c.close()
}

func readFrame(ctx context.Context, ws *websocket.Conn) (acp.Frame, error) {
	_, raw, err := ws.Read(ctx)
	if err != nil {
		return acp.Frame{}, err
	}
	var f acp.Frame
	if err := json.Unmarshal(raw, &f); err != nil {
		return acp.Frame{}, fmt.Errorf("server: decode frame: %w", err)
	}
	return f, nil
}

func (h *Hub) readLoop(ctx context.Context, nodeID string, n *nodeState, c *conn) {
	for {
		f, err := readFrame(ctx, c.ws)
		if err != nil {
			return
		}
		if err := h.handleFrame(ctx, nodeID, n, c, f); err != nil {
			// A retired connection has nothing to say and no one to say it to:
			// its reply would only race the live session's frames.
			if errors.Is(err, errNotOwner) {
				continue
			}
			_ = c.write(ctx, acp.NewResultFrame(f.ID, false, err.Error()))
		}
	}
}

func (h *Hub) handleFrame(ctx context.Context, nodeID string, n *nodeState, c *conn, f acp.Frame) error {
	switch f.Type {
	case acp.FrameSnapshot:
		if err := f.Validate(); err != nil {
			return err
		}
		n.mu.Lock()
		// The ownership check and the mutation share one lock, so a connection
		// retired between reading the frame and taking the lock cannot apply its
		// stale view over the live session's.
		if n.conn != c {
			n.mu.Unlock()
			return errNotOwner
		}
		err := n.applySnapshot(f, c)
		n.mu.Unlock()
		return err

	case acp.FrameEvent:
		if err := f.Validate(); err != nil {
			return err
		}
		n.mu.Lock()
		if n.conn != c {
			n.mu.Unlock()
			return errNotOwner
		}
		err := n.applyEvent(f, h.cfg.ReplayWindow)
		n.mu.Unlock()
		if err != nil {
			return err
		}
		// A retry is acknowledged even when it was already applied: the
		// connector needs to know its event is durable, not that it was novel.
		return c.write(ctx, acp.NewAckFrame(f.SeqValue()))

	case acp.FrameResult:
		if err := f.Validate(); err != nil {
			return err
		}
		return n.resolveResult(f, c)

	case acp.FramePong:
		if err := f.Validate(); err != nil {
			return err
		}
		n.mu.Lock()
		if n.conn != c {
			n.mu.Unlock()
			return errNotOwner
		}
		// Only a pong that answers an outstanding ping proves the connector is
		// alive. A repeated, old or unrelated nonce must not clear the miss
		// counter: otherwise a connector that answers nothing current could
		// keep its units looking known by replaying one stale pong.
		id, ok := parsePingNonce(f.Nonce)
		if !ok {
			n.mu.Unlock()
			return nil
		}
		if _, ok := n.outstanding[id]; !ok {
			n.mu.Unlock()
			return nil
		}
		delete(n.outstanding, id)
		n.missed = 0
		n.stale = false
		n.mu.Unlock()
		return nil

	case acp.FrameHello:
		return fmt.Errorf("server: duplicate hello")

	default:
		return fmt.Errorf("server: unexpected frame %q from connector", f.Type)
	}
}

// pingNonce is the wire form of a heartbeat nonce. The node id is carried so a
// log or a test reads which node a ping belonged to; the id alone is what the
// outstanding set keys on.
func pingNonce(nodeID string, id uint64) string {
	return fmt.Sprintf("%s-%d", nodeID, id)
}

// parsePingNonce splits a pong nonce back into its sequence number. A nonce
// this bastion never minted parses as not-ok and is ignored, so a connector
// cannot conjure an answer.
func parsePingNonce(nonce string) (uint64, bool) {
	i := strings.LastIndexByte(nonce, '-')
	if i < 0 || i+1 >= len(nonce) {
		return 0, false
	}
	id, err := strconv.ParseUint(nonce[i+1:], 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

// pingLoop pings every PingInterval. Two missed pings mark the node stale.
//
// Liveness is counted on the tick, before the write, so a write that stalls
// cannot suppress the stale verdict. The write itself is bounded by
// PingTimeout: a ping that cannot reach a peer within one interval is a socket
// that is not draining, which 0004 already calls stale. Disconnecting on that
// failure reaches the same verdict sooner, and it is why the miss counter can
// actually reach two instead of parking forever behind a held writeToken.
func (h *Hub) pingLoop(ctx context.Context, nodeID string, n *nodeState, c *conn) {
	ticker := time.NewTicker(h.cfg.PingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		n.mu.Lock()
		// A retired connection must not count pings against the node that
		// replaced it, and must not clear its stale mark either.
		if n.conn != c {
			n.mu.Unlock()
			return
		}
		// missed counts pings that went unanswered for a full interval. Two of
		// those is the 0004 rule: a silent connector is a cue to look.
		if n.missed >= 2 {
			n.stale = true
		}
		n.missed++
		// The nonce comes from a counter that never resets, so a nonce is never
		// reused and a late pong cannot answer a later ping. Only a nonce that
		// is still outstanding counts as an answer.
		n.pingID++
		id := n.pingID
		if n.outstanding == nil {
			n.outstanding = map[uint64]struct{}{}
		}
		n.outstanding[id] = struct{}{}
		// Keep the set bounded: drop anything older than the newest
		// outstandingPings ids. Those pings are already accounted for by the
		// miss counter, so their pongs are stale by definition.
		for old := range n.outstanding {
			if old+outstandingPings-1 < id {
				delete(n.outstanding, old)
			}
		}
		nonce := pingNonce(nodeID, id)
		n.mu.Unlock()

		wctx, wcancel := context.WithTimeout(ctx, h.cfg.PingTimeout)
		err := c.write(wctx, acp.NewPingFrame(nonce))
		wcancel()
		if err != nil {
			h.disconnect(nodeID, c)
			return
		}
	}
}
