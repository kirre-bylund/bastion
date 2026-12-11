package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/kirre-bylund/bastion/internal/acp"
)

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
	cancel context.CancelFunc

	// writeMu serializes frames so they reach the wire in the order bastion
	// produced them.
	writeMu   sync.Mutex
	closeOnce sync.Once
}

func (c *conn) write(ctx context.Context, f acp.Frame) error {
	raw, err := json.Marshal(f)
	if err != nil {
		return fmt.Errorf("server: marshal frame: %w", err)
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.ws.Write(ctx, websocket.MessageText, raw)
}

func (c *conn) close() {
	c.closeOnce.Do(func() {
		// Cancel first: it unblocks any write in flight, so close cannot wait on
		// a peer that stopped reading.
		c.cancel()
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
	c := &conn{ws: ws, cancel: cancel}
	defer c.close()
	defer cancel()

	// The first frame must be hello. Anything else is a protocol error.
	hello, err := readFrame(ctx, ws)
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
	replay, needSnapshot := n.resume(hello.Since)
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
	if err := c.write(ctx, acp.NewWelcomeFrame(nodeID, h.cfg.Now(), limits, needSnapshot)); err != nil {
		h.disconnect(nodeID, c)
		return
	}

	// Resume replays from the cursor and asks for no snapshot. A fresh connect
	// asks for one.
	for _, f := range replay {
		if err := c.write(ctx, f); err != nil {
			h.disconnect(nodeID, c)
			return
		}
	}

	go h.pingLoop(ctx, nodeID, c)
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
		n.applySnapshot(f)
		n.mu.Unlock()
		return nil

	case acp.FrameEvent:
		if err := f.Validate(); err != nil {
			return err
		}
		n.mu.Lock()
		err := n.applyEvent(f, h.cfg.ReplayWindow)
		n.mu.Unlock()
		if err != nil {
			return err
		}
		return c.write(ctx, acp.NewAckFrame(f.SeqValue()))

	case acp.FrameResult:
		if err := f.Validate(); err != nil {
			return err
		}
		n.resolveResult(f)
		return nil

	case acp.FramePong:
		if err := f.Validate(); err != nil {
			return err
		}
		n.mu.Lock()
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

// pingLoop pings every PingInterval. Two missed pings mark the node stale.
func (h *Hub) pingLoop(ctx context.Context, nodeID string, c *conn) {
	ticker := time.NewTicker(h.cfg.PingInterval)
	defer ticker.Stop()

	h.mu.Lock()
	n := h.nodes[nodeID]
	h.mu.Unlock()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		n.mu.Lock()
		// missed counts pings that went unanswered for a full interval. Two of
		// those is the 0004 rule: a silent connector is a cue to look.
		if n.missed >= 2 {
			n.stale = true
		}
		n.missed++
		nonce := fmt.Sprintf("%s-%d", nodeID, n.missed)
		n.mu.Unlock()

		if err := c.write(ctx, acp.NewPingFrame(nonce)); err != nil {
			return
		}
	}
}
