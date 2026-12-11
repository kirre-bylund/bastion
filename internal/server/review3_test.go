package server

import (
	"context"
	"encoding/json"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kirre-bylund/bastion/internal/acp"
)

// TestStalledHelloBoundedByHandshakeTimeout is the acceptance test for the
// handshake read. A connector that upgrades and then never sends hello would
// otherwise hold its socket and handler forever: the heartbeat has not started
// and the connection is not registered, so no replacement can retire it.
func TestStalledHelloBoundedByHandshakeTimeout(t *testing.T) {
	h, srv := newTestServer(t, Config{StartupTimeout: 150 * time.Millisecond})

	token, err := h.Tokens().Mint("laptop")
	if err != nil {
		t.Fatalf("mint token: %v", err)
	}
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/connect"
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	raw, _, err := dialRaw(ctx, url, token)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer raw.CloseNow()

	// Never send hello. The server must give up on its own.
	rctx, rcancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer rcancel()
	start := time.Now()
	_, _, err = raw.Read(rctx)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("the server sent a frame to a connector that never said hello")
	}
	if rctx.Err() != nil {
		t.Fatalf("the stalled hello read was not bounded: still open after %v", elapsed)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("the stalled hello read took %v to be bounded", elapsed)
	}
}

// TestBaselineRequestInvalidatesResumability is the acceptance test for
// resumability across a requested baseline. If a connection is asked for a
// snapshot and drops before supplying it, the old baseline is no longer one
// bastion can vouch for: a later reconnect with a cursor in the old replay
// window must not be accepted as a resume, or it would clear awaitingBaseline
// and expose cached units the requested snapshot never confirmed.
func TestBaselineRequestInvalidatesResumability(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot([]acp.Unit{{ID: "w1p1", Status: acp.StatusWorking}}, nil, nil, 10)
	fc.event(11, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusBlocked})
	fc.event(12, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusWorking})
	fc.close()
	waitDisconnected(t, h, "laptop")

	// A cursor beyond what bastion saw cannot be replayed, so bastion asks for
	// a baseline. The connector drops before supplying it.
	ahead := uint64(99)
	fc2 := dial(t, h, srv, "laptop")
	if w := fc2.hello(testNode("laptop", acp.CapReport), &ahead); w.Snapshot == nil || !*w.Snapshot {
		t.Fatal("a cursor beyond the cursor must ask for a snapshot")
	}
	fc2.close()
	waitDisconnected(t, h, "laptop")

	// The old replay window still holds 11 and 12, so a cursor of 10 looks
	// resumable. It is not: the baseline bastion asked for never arrived.
	old := uint64(10)
	fc3 := dial(t, h, srv, "laptop")
	welcome := fc3.hello(testNode("laptop", acp.CapReport), &old)
	if welcome.Snapshot == nil || !*welcome.Snapshot {
		t.Fatal("a cursor in the old window was accepted as a resume after the requested baseline never arrived")
	}
	if replayed := h.Replayed("laptop"); len(replayed) != 0 {
		t.Fatalf("replayed %v, want nothing when a snapshot is requested", replayed)
	}
	units := h.Units("laptop")
	if len(units) != 1 || !units[0].Unknown {
		t.Fatalf("units = %+v, want the cached unit unknown until the baseline arrives", units)
	}

	// The baseline arrives and resumability is restored.
	fc3.snapshot([]acp.Unit{{ID: "w1p1", Status: acp.StatusIdle}}, nil, nil, 20)
	waitSeq(t, h, "laptop", 20)
	if units := h.Units("laptop"); len(units) != 1 || units[0].Unknown {
		t.Fatalf("units = %+v, want the rebaselined unit known", units)
	}
	fc3.close()
	waitDisconnected(t, h, "laptop")

	at := uint64(20)
	fc4 := dial(t, h, srv, "laptop")
	if w := fc4.hello(testNode("laptop", acp.CapReport), &at); w.Snapshot == nil || *w.Snapshot {
		t.Fatal("a cursor at the new baseline is held; no snapshot is needed")
	}
}

// TestUnrelatedPongDoesNotClearMisses is the acceptance test for pong
// correlation. Only a pong that answers an outstanding ping proves the
// connector is alive. A repeated or unrelated nonce must not keep the units
// looking known while every current ping goes unanswered.
func TestUnrelatedPongDoesNotClearMisses(t *testing.T) {
	h, srv := newTestServer(t, Config{PingInterval: 20 * time.Millisecond})
	fc := dial(t, h, srv, "laptop")
	fc.mu.Lock()
	fc.autoPong = false
	fc.mu.Unlock()
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot([]acp.Unit{{ID: "w1p1", Status: acp.StatusWorking}}, nil, nil, 1)
	waitUnits(t, h, "laptop", 1)

	// Answer nothing current, but keep sending a nonce that never belonged to
	// an outstanding ping.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
			_ = fc.send(acp.NewPongFrame("laptop-0"))
		}
	}()
	defer func() {
		close(stop)
		wg.Wait()
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if h.Stale("laptop") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !h.Stale("laptop") {
		t.Fatal("unrelated pongs kept the node looking live while every ping went unanswered")
	}
	units := h.Units("laptop")
	if len(units) != 1 || !units[0].Unknown {
		t.Fatalf("units = %+v, want one unknown unit", units)
	}
}

// TestReplayEvictionDoesNotCopyWindow is the acceptance test for replay
// eviction cost. Once the window is full, every event must cost one frame, not
// a copy of the whole retained window under the node lock.
//
// The check is bytes allocated per event rather than wall-clock time, so it
// does not depend on how fast the machine is. A full-window copy is hundreds of
// kilobytes per event with the default window; a ring buffer is a few hundred
// bytes.
func TestReplayEvictionDoesNotCopyWindow(t *testing.T) {
	const window = 512
	n := &nodeState{units: map[string]acp.Unit{}, asks: map[string]acp.Ask{}, synced: true}

	event := func(seq uint64) acp.Frame {
		f, err := acp.NewEventFrame(seq, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusWorking})
		if err != nil {
			t.Fatalf("build event: %v", err)
		}
		return f
	}

	// Fill the window so every measured event evicts.
	for seq := uint64(1); seq <= window; seq++ {
		if err := n.applyEvent(event(seq), window); err != nil {
			t.Fatalf("apply event %d: %v", seq, err)
		}
	}

	const measured = 200
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < measured; i++ {
		if err := n.applyEvent(event(uint64(window + 1 + i)), window); err != nil {
			t.Fatalf("apply event: %v", err)
		}
	}
	runtime.ReadMemStats(&after)

	perEvent := float64(after.TotalAlloc-before.TotalAlloc) / measured
	// A full-window copy is ~512 frames, well over 100KB. The ring buffer and
	// the event decode together are a few hundred bytes.
	if perEvent > 20_000 {
		t.Fatalf("each event allocated %.0f bytes with a %d-frame window; "+
			"the retained window is copied on every eviction", perEvent, window)
	}

	// The window still holds exactly the newest frames, oldest first.
	replay, needSnapshot := n.resume(&n.seq)
	if needSnapshot {
		t.Fatal("a cursor at the node's own seq must be held")
	}
	if len(replay) != 0 {
		t.Fatalf("replayed %d frames from the node's own seq, want 0", len(replay))
	}
	oldest := uint64(measured)
	replay, needSnapshot = n.resume(&oldest)
	if needSnapshot {
		t.Fatalf("a cursor at the floor %d must be held", oldest)
	}
	if len(replay) != window {
		t.Fatalf("replayed %d frames from the floor, want the %d-frame window", len(replay), window)
	}
	if got := replay[0].SeqValue(); got != uint64(measured+1) {
		t.Fatalf("oldest retained seq = %d, want %d", got, measured+1)
	}
	if got := n.floor; got != uint64(measured) {
		t.Fatalf("floor = %d, want %d", got, measured)
	}
}

// TestMessageWithoutSeqRejected is the acceptance test for message identity. A
// message without a seq, or with a null one, decodes as Seq 0; two such events
// at different envelope sequences would both advance the cursor while
// appendMessage replaced the first with the second, and a corrected retry would
// then look already applied.
func TestMessageWithoutSeqRejected(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot(nil, nil, nil, 0)

	// A message event whose object has no seq is refused and not acknowledged.
	fc.sendEvent(1, acp.EventMessage, json.RawMessage(`{"key":"k","body":"b"}`))
	refusal := fc.waitResults(1)
	if refusal.OK == nil || *refusal.OK {
		t.Fatalf("result = %+v, want the seq-less message refused", refusal)
	}
	if !strings.Contains(refusal.Error, "seq") {
		t.Fatalf("error %q must name the missing seq", refusal.Error)
	}
	if got := h.Seq("laptop"); got != 0 {
		t.Fatalf("seq = %d, want 0; a seq-less message moved the cursor", got)
	}

	// A null seq is the same defect.
	fc.sendEvent(2, acp.EventMessage, json.RawMessage(`{"seq":null,"key":"k","body":"b"}`))
	refusal = fc.waitResults(2)
	if refusal.OK == nil || *refusal.OK {
		t.Fatalf("result = %+v, want the null-seq message refused", refusal)
	}
	if got := h.Seq("laptop"); got != 0 {
		t.Fatalf("seq = %d, want 0; a null-seq message moved the cursor", got)
	}

	// An explicit zero is a valid seq and is accepted.
	fc.event(3, acp.EventMessage, acp.Message{Seq: 0, Key: "k", Body: "zero"})
	if msgs := h.Messages("laptop"); len(msgs) != 1 || msgs[0].Seq != 0 {
		t.Fatalf("messages = %+v, want the explicit seq 0 entry", msgs)
	}
}
