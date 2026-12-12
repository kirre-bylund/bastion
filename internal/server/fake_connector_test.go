package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/kirre-bylund/bastion/internal/acp"
)

// fakeConnector is a test client that speaks ACP. It is the connector's side of
// the wire, so the server is testable without dm.
type fakeConnector struct {
	t     *testing.T
	ws    *websocket.Conn
	url   string
	token string

	mu      sync.Mutex
	frames  []acp.Frame
	results map[string]acp.Frame
	// autoPong answers pings, so a healthy connector stays healthy.
	autoPong bool
	// autoAck is unused: the server acks, the connector does not.
	closed bool
}

// newTestServer starts a hub and returns its URL and token store.
func newTestServer(t *testing.T, cfg Config) (*Hub, *httptest.Server) {
	t.Helper()
	h := New(cfg)
	srv := httptest.NewServer(h.Handler())
	t.Cleanup(srv.Close)
	return h, srv
}

// dial connects a fake connector for nodeID with a freshly minted token.
func dial(t *testing.T, h *Hub, srv *httptest.Server, nodeID string) *fakeConnector {
	t.Helper()
	token, err := h.Tokens().Mint(nodeID)
	if err != nil {
		t.Fatalf("mint token: %v", err)
	}
	return dialWithToken(t, srv, nodeID, token)
}

func dialWithToken(t *testing.T, srv *httptest.Server, nodeID, token string) *fakeConnector {
	t.Helper()
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/connect"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ws, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + token}},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	fc := &fakeConnector{t: t, ws: ws, url: url, token: token, results: map[string]acp.Frame{}, autoPong: true}
	t.Cleanup(func() { _ = ws.CloseNow() })
	go fc.readLoop()
	return fc
}

func (f *fakeConnector) readLoop() {
	for {
		_, raw, err := f.ws.Read(context.Background())
		if err != nil {
			f.mu.Lock()
			f.closed = true
			f.mu.Unlock()
			return
		}
		var frame acp.Frame
		if err := json.Unmarshal(raw, &frame); err != nil {
			return
		}
		f.mu.Lock()
		f.frames = append(f.frames, frame)
		if frame.Type == acp.FrameResult {
			f.results[frame.ID] = frame
		}
		autoPong := f.autoPong
		f.mu.Unlock()

		if frame.Type == acp.FramePing && autoPong {
			_ = f.send(acp.NewPongFrame(frame.Nonce))
		}
	}
}

func (f *fakeConnector) send(frame acp.Frame) error {
	raw, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return f.ws.Write(ctx, websocket.MessageText, raw)
}

// hello sends hello and returns the welcome frame.
func (f *fakeConnector) hello(node acp.Node, since *uint64) acp.Frame {
	f.t.Helper()
	if err := f.send(acp.NewHelloFrame(acp.Version, node, since)); err != nil {
		f.t.Fatalf("send hello: %v", err)
	}
	return f.waitFor(acp.FrameWelcome)
}

// waitFor returns the first frame of the given type, waiting for it to arrive.
func (f *fakeConnector) waitFor(typ acp.FrameType) acp.Frame {
	f.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		f.mu.Lock()
		for _, frame := range f.frames {
			if frame.Type == typ {
				f.mu.Unlock()
				return frame
			}
		}
		f.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	f.t.Fatalf("timed out waiting for a %q frame; got %v", typ, f.types())
	return acp.Frame{}
}

// framesOf returns every frame of a type received so far.
func (f *fakeConnector) framesOf(typ acp.FrameType) []acp.Frame {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []acp.Frame
	for _, frame := range f.frames {
		if frame.Type == typ {
			out = append(out, frame)
		}
	}
	return out
}

func (f *fakeConnector) types() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.frames))
	for _, frame := range f.frames {
		out = append(out, string(frame.Type))
	}
	return out
}

// close drops the connection the way a network failure would.
func (f *fakeConnector) close() {
	_ = f.ws.CloseNow()
}

// snapshot sends a full snapshot.
func (f *fakeConnector) snapshot(units []acp.Unit, asks []acp.Ask, messages []acp.Message, seq uint64) {
	f.t.Helper()
	if err := f.send(acp.NewSnapshotFrame(units, asks, messages, seq)); err != nil {
		f.t.Fatalf("send snapshot: %v", err)
	}
}

// event sends an event and waits for the ack for that seq.
//
// Only acks received after the send count. An ack for the same seq from an
// earlier send would otherwise satisfy the wait immediately, so a retry would
// return before the server had processed it and the test would assert on state
// the retry had not yet touched.
func (f *fakeConnector) event(seq uint64, kind acp.EventKind, obj any) {
	f.t.Helper()
	frame, err := acp.NewEventFrame(seq, kind, obj)
	if err != nil {
		f.t.Fatalf("build event: %v", err)
	}
	f.mu.Lock()
	before := len(f.frames)
	f.mu.Unlock()
	if err := f.send(frame); err != nil {
		f.t.Fatalf("send event: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		f.mu.Lock()
		var acks []acp.Frame
		for _, got := range f.frames[before:] {
			if got.Type == acp.FrameAck {
				acks = append(acks, got)
			}
		}
		f.mu.Unlock()
		for _, ack := range acks {
			if ack.SeqValue() == seq {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	f.t.Fatalf("timed out waiting for an ack for seq %d; got %v", seq, seqsOf(f.framesOf(acp.FrameAck)))
}

// waitForCommand waits for a command frame and returns it.
func (f *fakeConnector) waitForCommand() acp.Frame {
	f.t.Helper()
	return f.waitFor(acp.FrameCommand)
}

// result sends a result for a command.
func (f *fakeConnector) result(id string, ok bool, errText string) {
	f.t.Helper()
	if err := f.send(acp.NewResultFrame(id, ok, errText)); err != nil {
		f.t.Fatalf("send result: %v", err)
	}
}

func (f *fakeConnector) String() string {
	return fmt.Sprintf("fakeConnector(%s)", f.url)
}

// dialRaw dials without a token, for the auth tests.
func dialRaw(ctx context.Context, url, token string) (*websocket.Conn, *http.Response, error) {
	opts := &websocket.DialOptions{}
	if token != "" {
		opts.HTTPHeader = http.Header{"Authorization": []string{"Bearer " + token}}
	}
	return websocket.Dial(ctx, url, opts)
}

// waitResults returns the nth result frame received so far.
func (f *fakeConnector) waitResults(n int) acp.Frame {
	f.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if got := f.framesOf(acp.FrameResult); len(got) >= n {
			return got[n-1]
		}
		time.Sleep(5 * time.Millisecond)
	}
	f.t.Fatalf("timed out waiting for %d result frames; got %d", n, len(f.framesOf(acp.FrameResult)))
	return acp.Frame{}
}

// sendEvent sends an event without waiting for an ack, for the frames that are
// expected to be refused.
func (f *fakeConnector) sendEvent(seq uint64, kind acp.EventKind, obj any) {
	f.t.Helper()
	frame, err := acp.NewEventFrame(seq, kind, obj)
	if err != nil {
		f.t.Fatalf("build event: %v", err)
	}
	if err := f.send(frame); err != nil {
		f.t.Fatalf("send event: %v", err)
	}
}
