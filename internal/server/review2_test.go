package server

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/kirre-bylund/bastion/internal/acp"
)

// waitUnits waits until the node reports want units.
func waitUnits(t *testing.T, h *Hub, nodeID string, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(h.Units(nodeID)) == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("units = %+v, want %d", h.Units(nodeID), want)
}

// waitResults waits until at least n result frames have arrived and returns the
// nth (1-based).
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

// TestMissingIDsRejectedOnIngestion is the acceptance test for object identity.
// An object with no id is stored under the empty string and advances the cursor,
// after which a corrected retry at the same seq looks already applied and is
// ignored. Both ingestion paths must refuse it before touching state.
func TestMissingIDsRejectedOnIngestion(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot(nil, nil, nil, 0)

	// A snapshot carrying an id-less unit is refused whole: nothing in it is
	// applied, so the cursor does not move.
	fc.snapshot([]acp.Unit{{ID: "", Status: acp.StatusWorking}}, nil, nil, 5)
	refusal := fc.waitResults(1)
	if refusal.OK == nil || *refusal.OK {
		t.Fatalf("result = %+v, want the id-less snapshot refused", refusal)
	}
	if !strings.Contains(refusal.Error, "id") {
		t.Fatalf("error %q must name the missing id", refusal.Error)
	}
	if got := h.Seq("laptop"); got != 0 {
		t.Fatalf("seq = %d, want 0; an id-less snapshot moved the cursor", got)
	}
	if units := h.Units("laptop"); len(units) != 0 {
		t.Fatalf("units = %+v, want none; an id-less snapshot was applied", units)
	}

	// An id-less ask in a snapshot is refused too.
	fc.snapshot(nil, []acp.Ask{{ID: "", Title: "which base?"}}, nil, 6)
	refusal = fc.waitResults(2)
	if refusal.OK == nil || *refusal.OK {
		t.Fatalf("result = %+v, want the id-less ask refused", refusal)
	}

	// An id-less unit event is refused and not acknowledged: acknowledging it
	// would tell the connector a seq is durable that bastion cannot use.
	fc.sendEvent(1, acp.EventUnit, acp.Unit{ID: "", Status: acp.StatusWorking})
	refusal = fc.waitResults(3)
	if refusal.OK == nil || *refusal.OK {
		t.Fatalf("result = %+v, want the id-less unit event refused", refusal)
	}
	if got := h.Seq("laptop"); got != 0 {
		t.Fatalf("seq = %d, want 0; an id-less event moved the cursor", got)
	}
	if units := h.Units("laptop"); len(units) != 0 {
		t.Fatalf("units = %+v, want none; an id-less event was stored", units)
	}

	// A gone event with no id would acknowledge an unusable event.
	fc.sendEvent(2, acp.EventGone, acp.Gone{ID: ""})
	refusal = fc.waitResults(4)
	if refusal.OK == nil || *refusal.OK {
		t.Fatalf("result = %+v, want the id-less gone event refused", refusal)
	}

	// The corrected retry at the same seq is applied, not ignored.
	fc.event(1, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusWorking})
	waitUnits(t, h, "laptop", 1)
	if got := h.Seq("laptop"); got != 1 {
		t.Fatalf("seq = %d, want 1; the corrected retry was ignored", got)
	}
}

// TestReconnectKeepsUnitsUnknownUntilBaseline is the acceptance test for
// synchronization being separate from liveness. A reconnect that needs a
// snapshot has no baseline for the session it is now talking to, so the cached
// units must stay unknown until that snapshot arrives. Answering pings proves
// the socket is alive, not that the state is current.
func TestReconnectKeepsUnitsUnknownUntilBaseline(t *testing.T) {
	h, srv := newTestServer(t, Config{PingInterval: 20 * time.Millisecond})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot([]acp.Unit{{ID: "w1p1", Status: acp.StatusWorking}}, nil, nil, 1)
	waitUnits(t, h, "laptop", 1)

	fc.close()
	waitDisconnected(t, h, "laptop")

	// The connector lost its state and redials with no cursor, so bastion asks
	// for a fresh baseline.
	fc2 := dial(t, h, srv, "laptop")
	welcome := fc2.hello(testNode("laptop", acp.CapReport), nil)
	if welcome.Snapshot == nil || !*welcome.Snapshot {
		t.Fatal("a connector with no cursor must be asked for a snapshot")
	}

	// Let the heartbeat run and be answered. Liveness is not synchronization:
	// a pong must not republish the previous connection's working state.
	fc2.waitFor(acp.FramePing)
	time.Sleep(100 * time.Millisecond)

	units := h.Units("laptop")
	if len(units) != 1 {
		t.Fatalf("units = %+v, want the cached unit", units)
	}
	if !units[0].Unknown {
		t.Fatalf("units = %+v, want unknown until the requested baseline arrives; "+
			"the previous connection's working state was republished", units)
	}

	// The baseline arrives and the units become known again.
	fc2.snapshot([]acp.Unit{{ID: "w1p1", Status: acp.StatusIdle}}, nil, nil, 2)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		u := h.Units("laptop")
		if len(u) == 1 && !u[0].Unknown && u[0].Status == acp.StatusIdle {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("units = %+v, want the rebaselined idle unit", h.Units("laptop"))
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
		n.log = append(n.log, f)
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

// TestHeartbeatWriteBounded is the acceptance test for the heartbeat. If another
// writer holds the wire because the peer stopped reading, the ping loop must not
// park forever after counting one miss: the node would never be marked stale.
func TestHeartbeatWriteBounded(t *testing.T) {
	h, srv := newTestServer(t, Config{
		PingInterval: 20 * time.Millisecond,
		PingTimeout:  50 * time.Millisecond,
	})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot([]acp.Unit{{ID: "w1p1", Status: acp.StatusWorking}}, nil, nil, 1)
	waitUnits(t, h, "laptop", 1)

	n := h.node("laptop")
	n.mu.Lock()
	c := n.conn
	n.mu.Unlock()
	if c == nil {
		t.Fatal("no live connection")
	}
	// Stand in for a write parked on a peer that stopped reading: the token is
	// held, so the heartbeat's own write cannot reach the wire.
	c.writeToken <- struct{}{}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if h.Stale("laptop") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !h.Stale("laptop") {
		t.Fatal("a heartbeat that could not write never marked the node stale")
	}
	units := h.Units("laptop")
	if len(units) != 1 || !units[0].Unknown {
		t.Fatalf("units = %+v, want one unknown unit", units)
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
