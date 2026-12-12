package server

import (
	"context"
	"encoding/json"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/kirre-bylund/bastion/internal/acp"
)

func seqsOf(frames []acp.Frame) []uint64 {
	out := make([]uint64, 0, len(frames))
	for _, f := range frames {
		out = append(out, f.SeqValue())
	}
	return out
}

// TestResumeReplaysOnlyEventsAfterCursor is the acceptance test for resume: a
// connector that reconnects with since receives only the events after that
// cursor, and no snapshot is requested.
func TestResumeReplaysOnlyEventsAfterCursor(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot(nil, nil, nil, 0)

	fc.event(1, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusWorking})
	fc.event(2, acp.EventUnit, acp.Unit{ID: "w1p2", Status: acp.StatusIdle})
	fc.event(3, acp.EventMessage, acp.Message{Seq: 3, Key: "k", Body: "third"})

	// The connector drops. Its cursor is 2: it delivered 1 and 2, not 3.
	fc.close()
	waitDisconnected(t, h, "laptop")

	cursor := uint64(2)
	fc2 := dial(t, h, srv, "laptop")
	welcome := fc2.hello(testNode("laptop", acp.CapReport), &cursor)

	if welcome.Snapshot == nil || *welcome.Snapshot {
		t.Fatal("a resume from a held cursor must not ask for a snapshot")
	}

	// Exactly one event comes back, and it is the one after the cursor.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(fc2.framesOf(acp.FrameEvent)) >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	events := fc2.framesOf(acp.FrameEvent)
	if len(events) != 1 {
		t.Fatalf("replayed %d events, want exactly 1: %v", len(events), seqsOf(events))
	}
	if got := events[0].SeqValue(); got != 3 {
		t.Fatalf("replayed seq %d, want 3", got)
	}
	if got := h.Replayed("laptop"); len(got) != 1 || got[0] != 3 {
		t.Fatalf("hub replayed %v, want [3]", got)
	}

	// The state the connector never re-sent is still there: resume is not a
	// snapshot, so bastion kept what it had.
	if units := h.Units("laptop"); len(units) != 2 {
		t.Fatalf("units = %+v, want the two from before the drop", units)
	}
}

// TestResumeWithoutHeldCursorAsksForSnapshot proves the other half: a cursor
// bastion cannot replay from falls back to a snapshot.
func TestResumeWithoutHeldCursorAsksForSnapshot(t *testing.T) {
	h, srv := newTestServer(t, Config{ReplayWindow: 2})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot(nil, nil, nil, 0)

	for seq := uint64(1); seq <= 5; seq++ {
		fc.event(seq, acp.EventMessage, acp.Message{Seq: seq, Key: "k", Body: "x"})
	}
	fc.close()
	waitDisconnected(t, h, "laptop")

	// The window holds only 4 and 5, so a cursor of 1 is not held.
	cursor := uint64(1)
	fc2 := dial(t, h, srv, "laptop")
	welcome := fc2.hello(testNode("laptop", acp.CapReport), &cursor)
	if welcome.Snapshot == nil || !*welcome.Snapshot {
		t.Fatal("a cursor outside the replay window must ask for a snapshot")
	}
	if events := fc2.framesOf(acp.FrameEvent); len(events) != 0 {
		t.Fatalf("replayed %v, want nothing when a snapshot is requested", seqsOf(events))
	}
}

// TestResumeWithoutBaselineAsksForSnapshot proves a cursor alone is not enough:
// a bastion that has never received a snapshot has no state to resume onto, so
// it asks for one even when the cursor matches.
func TestResumeWithoutBaselineAsksForSnapshot(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot(nil, nil, nil, 0)
	fc.event(1, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusWorking})
	fc.close()
	waitDisconnected(t, h, "laptop")

	// A fresh hub has the same node id but no baseline.
	h2, srv2 := newTestServer(t, Config{})
	cursor := uint64(1)
	fc2 := dial(t, h2, srv2, "laptop")
	welcome := fc2.hello(testNode("laptop", acp.CapReport), &cursor)
	if welcome.Snapshot == nil || !*welcome.Snapshot {
		t.Fatal("a bastion with no baseline must ask for a snapshot")
	}
}

// TestReplayFloorDoesNotAssumeContiguousSeqs is the acceptance test for the
// replay floor. The protocol only requires seqs to grow, so after snapshot 40
// and event 42 a cursor of 40 is fully held even though 41 never existed.
func TestReplayFloorDoesNotAssumeContiguousSeqs(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot(nil, nil, nil, 40)
	waitSeq(t, h, "laptop", 40)

	// 41 may never exist: seqs only grow.
	fc.event(42, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusWorking})
	fc.close()
	waitDisconnected(t, h, "laptop")

	cursor := uint64(40)
	fc2 := dial(t, h, srv, "laptop")
	welcome := fc2.hello(testNode("laptop", acp.CapReport), &cursor)
	if welcome.Snapshot == nil || *welcome.Snapshot {
		t.Fatal("a cursor at the snapshot's seq is fully held; no snapshot is needed")
	}
	if replayed := h.Replayed("laptop"); len(replayed) != 1 || replayed[0] != 42 {
		t.Fatalf("replayed %v, want [42]", replayed)
	}

	// The floor also moves with eviction: the evicted seq is the last one a
	// cursor can no longer resume from.
	h2, srv2 := newTestServer(t, Config{ReplayWindow: 2})
	fc3 := dial(t, h2, srv2, "laptop")
	fc3.hello(testNode("laptop", acp.CapReport), nil)
	fc3.snapshot(nil, nil, nil, 0)
	for _, seq := range []uint64{10, 20, 30} {
		fc3.event(seq, acp.EventMessage, acp.Message{Seq: seq, Key: "k", Body: "x"})
	}
	n := h2.node("laptop")
	n.mu.Lock()
	floor := n.floor
	n.mu.Unlock()
	if floor != 10 {
		t.Fatalf("floor = %d, want 10; the evicted seq is the replay floor", floor)
	}

	// A cursor at the floor is held; one below it is not.
	fc3.close()
	waitDisconnected(t, h2, "laptop")
	atFloor := uint64(10)
	fc4 := dial(t, h2, srv2, "laptop")
	if w := fc4.hello(testNode("laptop", acp.CapReport), &atFloor); w.Snapshot == nil || *w.Snapshot {
		t.Fatal("a cursor at the floor is held; no snapshot is needed")
	}
	fc4.close()
	waitDisconnected(t, h2, "laptop")
	below := uint64(9)
	fc5 := dial(t, h2, srv2, "laptop")
	if w := fc5.hello(testNode("laptop", acp.CapReport), &below); w.Snapshot == nil || !*w.Snapshot {
		t.Fatal("a cursor below the floor is not held; a snapshot is needed")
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
		if err := n.applyEvent(event(uint64(window+1+i)), window); err != nil {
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

// TestStartupReplayBoundedByTimeout is the acceptance test for the startup
// phase. A reconnecting peer that stops reading a large replay must not park the
// handler forever after stale was cleared and before the heartbeat starts.
func TestStartupReplayBoundedByTimeout(t *testing.T) {
	h, srv := newTestServer(t, Config{
		StartupTimeout: 150 * time.Millisecond,
		ReplayWindow:   4096,
	})

	// A replay large enough that a peer which stops reading cannot drain it.
	body := strings.Repeat("x", 1<<16)
	n := h.node("laptop")
	n.mu.Lock()
	n.synced = true
	n.seq = 200
	n.floor = 0
	n.units["w1p1"] = acp.Unit{ID: "w1p1", Status: acp.StatusWorking}
	for i := uint64(1); i <= 200; i++ {
		f, err := acp.NewEventFrame(i, acp.EventMessage, acp.Message{Seq: i, Key: "k", Body: body})
		if err != nil {
			n.mu.Unlock()
			t.Fatalf("build event: %v", err)
		}
		n.log.append(f, 4096)
	}
	n.mu.Unlock()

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

	// A held cursor makes the server replay instead of asking for a snapshot.
	// This client never reads a byte of it.
	since := uint64(0)
	hello, err := json.Marshal(acp.NewHelloFrame(acp.Version, testNode("laptop", acp.CapReport), &since))
	if err != nil {
		t.Fatalf("marshal hello: %v", err)
	}
	if err := raw.Write(ctx, websocket.MessageText, hello); err != nil {
		t.Fatalf("send hello: %v", err)
	}

	// Wait for the connection to be installed before waiting for it to go: the
	// handler installs it after reading hello, so an immediate check would see
	// the pre-install state.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !h.Connected("laptop") {
		time.Sleep(5 * time.Millisecond)
	}
	if !h.Connected("laptop") {
		t.Fatal("the connection was never installed")
	}

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if !h.Connected("laptop") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if h.Connected("laptop") {
		t.Fatal("the startup replay was not bounded: the connection is still open")
	}
	if !h.Stale("laptop") {
		t.Fatal("a connection abandoned during startup left the node looking live")
	}
	units := h.Units("laptop")
	if len(units) != 1 || !units[0].Unknown {
		t.Fatalf("units = %+v, want one unknown unit after the startup timeout", units)
	}
}

// TestMessageHistoryInsertIsNotQuadratic is the acceptance test for message
// insertion cost. Messages are never evicted, so re-sorting the whole history
// per message makes sustained logging quadratic and holds n.mu for longer and
// longer. The history is already sorted, so the insert must find its place.
//
// The check is a scaling ratio rather than a wall-clock budget, so it does not
// depend on how fast the machine is: doubling the message count doubles the
// work when the insert is logarithmic, and quadruples it when the whole history
// is re-sorted.
func TestMessageHistoryInsertIsNotQuadratic(t *testing.T) {
	appendN := func(count int) time.Duration {
		n := &nodeState{}
		start := time.Now()
		for i := 1; i <= count; i++ {
			n.appendMessage(acp.Message{Seq: uint64(i), Key: "k", Body: "b"})
		}
		elapsed := time.Since(start)
		if len(n.messages) != count {
			t.Fatalf("messages = %d, want %d", len(n.messages), count)
		}
		for i := 1; i < len(n.messages); i++ {
			if n.messages[i-1].Seq >= n.messages[i].Seq {
				t.Fatalf("messages[%d].Seq = %d after %d; the history is not sorted",
					i, n.messages[i].Seq, n.messages[i-1].Seq)
			}
		}
		return elapsed
	}

	const small = 10000
	first := appendN(small)
	second := appendN(2 * small)

	// Both runs fast enough to be noise-dominated: nothing quadratic happened.
	if first < 50*time.Millisecond && second < 50*time.Millisecond {
		return
	}
	if ratio := float64(second) / float64(first); ratio > 3 {
		t.Fatalf("appending %d messages took %v and %d took %v (ratio %.1f); "+
			"the history is re-sorted per message", small, first, 2*small, second, ratio)
	}

	// Out-of-order inserts land in place, and a repeated seq replaces rather
	// than duplicates.
	n := &nodeState{}
	for i := 1; i <= 10; i++ {
		n.appendMessage(acp.Message{Seq: uint64(i), Key: "k", Body: "b"})
	}
	n.appendMessage(acp.Message{Seq: 7, Key: "k", Body: "replaced"})
	if len(n.messages) != 10 {
		t.Fatalf("messages = %d, want 10; a repeated seq was duplicated", len(n.messages))
	}
	if got := n.messages[6]; got.Seq != 7 || got.Body != "replaced" {
		t.Fatalf("messages[6] = %+v, want the replacement at seq 7", got)
	}
}
