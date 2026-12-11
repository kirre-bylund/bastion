package server

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/kirre-bylund/bastion/internal/acp"
)

// TestCommandCannotOvertakeWelcome is the acceptance test for the readiness
// gate. The connection is installed before its startup frames are written, so a
// command dispatched during the handshake must wait rather than become the first
// server frame.
//
// Config.Now is called between installing the connection and writing welcome, so
// it is the exact window the bug lives in. The test parks the handshake there,
// fires a command, and only then lets welcome go out.
func TestCommandCannotOvertakeWelcome(t *testing.T) {
	startup := make(chan struct{})
	release := make(chan struct{})
	h, srv := newTestServer(t, Config{
		Now: func() time.Time {
			close(startup)
			<-release
			return time.Now()
		},
	})

	fc := dial(t, h, srv, "laptop")
	if err := fc.send(acp.NewHelloFrame(acp.Version, testNode("laptop", acp.CapFocus), nil)); err != nil {
		t.Fatalf("send hello: %v", err)
	}

	// The connection is installed but its startup frames are not written yet.
	<-startup

	sent := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := h.SendCommand(ctx, "laptop", acp.Command{ID: "c1", Action: acp.ActionFocus, Target: "w1"})
		sent <- err
	}()

	// Give the command every chance to reach the wire before welcome does.
	time.Sleep(200 * time.Millisecond)
	close(release)

	fc.waitFor(acp.FrameWelcome)
	cmd := fc.waitForCommand()
	fc.result(cmd.ID, true, "")

	if err := <-sent; err != nil {
		t.Fatalf("command failed: %v", err)
	}

	types := fc.types()
	if len(types) < 2 {
		t.Fatalf("frames = %v, want welcome then command", types)
	}
	if types[0] != string(acp.FrameWelcome) {
		t.Fatalf("first server frame = %q, want %q; a command overtook the handshake",
			types[0], acp.FrameWelcome)
	}
}

// TestRetiredConnectionCannotMutateState is the acceptance test for ownership.
// A connection that a replacement has retired may still have frames in flight,
// but it must not apply them to the node the replacement now owns.
func TestRetiredConnectionCannotMutateState(t *testing.T) {
	h, srv := newTestServer(t, Config{})

	first := dial(t, h, srv, "laptop")
	first.hello(testNode("laptop", acp.CapFocus), nil)

	n := h.node("laptop")
	n.mu.Lock()
	retired := n.conn
	n.mu.Unlock()

	second := dial(t, h, srv, "laptop")
	second.hello(testNode("laptop", acp.CapFocus), nil)

	// A snapshot read by the retired connection before it was closed.
	ghost := acp.NewSnapshotFrame([]acp.Unit{{ID: "ghost", Status: acp.StatusWorking}}, nil, nil, 5)
	err := h.handleFrame(context.Background(), "laptop", n, retired, ghost)
	if !errors.Is(err, errNotOwner) {
		t.Fatalf("retired connection applied a snapshot: err = %v", err)
	}
	if units := h.Units("laptop"); len(units) != 0 {
		t.Fatalf("units = %+v, want none; a retired connection mutated state", units)
	}

	// A result from the retired connection must not complete the live
	// connection's command.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resCh := make(chan acp.Frame, 1)
	errCh := make(chan error, 1)
	go func() {
		result, err := h.SendCommand(ctx, "laptop", acp.Command{ID: "c1", Action: acp.ActionFocus, Target: "w1"})
		resCh <- result
		errCh <- err
	}()

	second.waitForCommand()

	if err := h.handleFrame(context.Background(), "laptop", n, retired,
		acp.NewResultFrame("c1", true, "")); !errors.Is(err, errNotOwner) {
		t.Fatalf("retired connection delivered a result: err = %v", err)
	}
	select {
	case <-resCh:
		t.Fatal("a retired connection completed the live command")
	case <-time.After(200 * time.Millisecond):
	}

	// The live connection's answer is the one that counts.
	second.result("c1", false, "not now")
	if err := <-errCh; err != nil {
		t.Fatalf("live result did not arrive: %v", err)
	}
	if result := <-resCh; result.OK == nil || *result.OK {
		t.Fatalf("result = %+v, want the live connection's refusal", result)
	}
}

// TestRetiredPingLoopDoesNotTouchNode proves the heartbeat obeys the same
// ownership rule: a connection that is not the node's live one must not count
// misses against it, even while its socket is still writable.
func TestRetiredPingLoopDoesNotTouchNode(t *testing.T) {
	h, srv := newTestServer(t, Config{PingInterval: 20 * time.Millisecond})

	live := dial(t, h, srv, "laptop")
	live.hello(testNode("laptop", acp.CapReport), nil)
	live.snapshot([]acp.Unit{{ID: "w1p1", Status: acp.StatusWorking}}, nil, nil, 1)

	n := h.node("laptop")

	// An open connection that is not the node's: a ping loop attached to it
	// would happily write and count misses. It belongs to another node, so it
	// stays open for the duration.
	stray := dial(t, h, srv, "desktop")
	stray.hello(testNode("desktop", acp.CapReport), nil)
	n.mu.Lock()
	notOwner := h.node("desktop").conn
	n.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.pingLoop(ctx, "laptop", n, notOwner)

	// Well past the two-missed-pings threshold.
	time.Sleep(150 * time.Millisecond)

	if h.Stale("laptop") {
		t.Fatal("a connection that does not own the node marked it stale")
	}
	n.mu.Lock()
	missed := n.missed
	n.mu.Unlock()
	if missed != 0 {
		t.Fatalf("laptop missed = %d, want 0; a non-owning ping loop counted against it", missed)
	}
}

// TestRegressingSnapshotRejected is the acceptance test for snapshot ordering.
// A snapshot behind the cursor would replace the state of a later seq while
// still advertising that later seq as the resumable baseline.
func TestRegressingSnapshotRejected(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)

	fc.snapshot([]acp.Unit{{ID: "u1", Status: acp.StatusDone}}, nil, nil, 100)
	waitSeq(t, h, "laptop", 100)

	fc.snapshot([]acp.Unit{{ID: "u0", Status: acp.StatusWorking}}, nil, nil, 80)

	refusal := fc.waitFor(acp.FrameResult)
	if refusal.OK == nil || *refusal.OK {
		t.Fatalf("result = %+v, want the regressing snapshot refused", refusal)
	}

	if got := h.Seq("laptop"); got != 100 {
		t.Fatalf("seq = %d, want the cursor held at 100", got)
	}
	units := h.Units("laptop")
	if len(units) != 1 || units[0].ID != "u1" || units[0].Status != acp.StatusDone {
		t.Fatalf("units = %+v, want the seq 100 state untouched", units)
	}
}

// TestIngestionIsIdempotent is the acceptance test for replay safety. Applying
// seq 1, seq 2, then retrying seq 1 must leave seq 2's state in place, keep the
// cursor at 2, and log the event once.
func TestIngestionIsIdempotent(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot(nil, nil, nil, 0)

	fc.event(1, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusWorking})
	fc.event(2, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusDone})

	// The connector retries seq 1. It still gets an ack: the event is durable,
	// it is simply not new.
	fc.event(1, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusWorking})

	units := h.Units("laptop")
	if len(units) != 1 || units[0].Status != acp.StatusDone {
		t.Fatalf("units = %+v, want the seq 2 state; a retry rewound it", units)
	}
	if got := h.Seq("laptop"); got != 2 {
		t.Fatalf("seq = %d, want 2", got)
	}

	// The replay log holds each seq once. A resume from 0 replays 1 and 2.
	fc.close()
	waitDisconnected(t, h, "laptop")

	cursor := uint64(0)
	fc2 := dial(t, h, srv, "laptop")
	fc2.hello(testNode("laptop", acp.CapReport), &cursor)
	replayed := h.Replayed("laptop")
	if len(replayed) != 2 || replayed[0] != 1 || replayed[1] != 2 {
		t.Fatalf("replayed %v, want [1 2]; the retry was logged twice", replayed)
	}
}

// TestDuplicateCommandIDRejected is the acceptance test for pending command
// identity. Two commands with one id would share a result channel and each
// other's cleanup.
func TestDuplicateCommandIDRejected(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapFocus), nil)
	fc.snapshot(nil, nil, nil, 0)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	firstDone := make(chan error, 1)
	go func() {
		_, err := h.SendCommand(ctx, "laptop", acp.Command{ID: "c1", Action: acp.ActionFocus, Target: "w1"})
		firstDone <- err
	}()
	fc.waitForCommand()

	_, err := h.SendCommand(ctx, "laptop", acp.Command{ID: "c1", Action: acp.ActionFocus, Target: "w1"})
	if err == nil {
		t.Fatal("a duplicate command id was accepted")
	}
	if !strings.Contains(err.Error(), "already pending") {
		t.Fatalf("error %q must say the id is already pending", err)
	}
	if cmds := fc.framesOf(acp.FrameCommand); len(cmds) != 1 {
		t.Fatalf("sent %d commands, want 1; the duplicate reached the wire", len(cmds))
	}

	// The first command's result still reaches the first caller.
	fc.result("c1", true, "")
	if err := <-firstDone; err != nil {
		t.Fatalf("the first command failed: %v", err)
	}
}

// TestWriteSerializationHonorsContext is the acceptance test for context-aware
// write serialization. A caller stuck behind another writer must be released by
// its own context rather than waiting for a connector that stopped reading.
func TestWriteSerializationHonorsContext(t *testing.T) {
	c := newConn(context.Background(), func() {}, nil)
	// Hold the token the way a write parked on a stalled peer would.
	c.writeToken <- struct{}{}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := c.write(ctx, acp.NewPingFrame("n1"))
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("write error = %v, want the context deadline", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("write waited %v behind the held token", elapsed)
	}
}

// TestWriteSerializationHonorsClose proves the connection's own lifetime also
// releases a writer: a closed connection must not strand a waiting write.
func TestWriteSerializationHonorsClose(t *testing.T) {
	c := newConn(context.Background(), func() {}, nil)
	c.writeToken <- struct{}{}
	close(c.done)

	err := c.write(context.Background(), acp.NewPingFrame("n1"))
	if !errors.Is(err, errConnClosed) {
		t.Fatalf("write error = %v, want errConnClosed", err)
	}
}

// TestDisconnectMarksStale is the acceptance test for liveness on a drop. The
// socket dying before two missed pings must not leave cached units looking
// known and working while Connected is false.
func TestDisconnectMarksStale(t *testing.T) {
	// A ping interval long enough that only the disconnect path can fire.
	h, srv := newTestServer(t, Config{PingInterval: time.Hour})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot([]acp.Unit{{ID: "w1p1", Status: acp.StatusWorking}}, nil, nil, 1)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && len(h.Units("laptop")) == 0 {
		time.Sleep(5 * time.Millisecond)
	}

	fc.close()
	waitDisconnected(t, h, "laptop")

	if !h.Stale("laptop") {
		t.Fatal("a dropped connection left the node looking live")
	}
	units := h.Units("laptop")
	if len(units) != 1 || !units[0].Unknown {
		t.Fatalf("units = %+v, want one unknown unit after the drop", units)
	}
}

// TestEmptyCommandIDRejected is the acceptance test for command validation. A
// command ACP rejects must never reach the wire, or its result would be rejected
// too and the caller would wait until cancellation.
func TestEmptyCommandIDRejected(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapFocus), nil)
	fc.snapshot(nil, nil, nil, 0)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := h.SendCommand(ctx, "laptop", acp.Command{ID: "", Action: acp.ActionFocus})
	if err == nil {
		t.Fatal("an empty command id was accepted")
	}
	if !strings.Contains(err.Error(), "id") {
		t.Fatalf("error %q must name the missing id", err)
	}
	if cmds := fc.framesOf(acp.FrameCommand); len(cmds) != 0 {
		t.Fatalf("sent %d commands, want none", len(cmds))
	}
}

// TestPendingCommandFailsOnConnectionClose is the acceptance test for pending
// command cleanup. With no deadline of its own, a caller must still be woken
// when the connection carrying its command dies.
func TestPendingCommandFailsOnConnectionClose(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapFocus), nil)
	fc.snapshot(nil, nil, nil, 0)

	done := make(chan error, 1)
	go func() {
		// No deadline: only the connection's lifetime can end this wait.
		_, err := h.SendCommand(context.Background(), "laptop",
			acp.Command{ID: "c1", Action: acp.ActionFocus, Target: "w1"})
		done <- err
	}()
	fc.waitForCommand()

	fc.close()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a command whose connection closed returned no error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the pending command was never woken by the connection close")
	}
}

// TestSnapshotAfterStateLossRebaselines proves the rejection has one narrow
// exception. A connector that reconnects without a cursor is declaring it holds
// no state, so the snapshot bastion asked for is a new baseline: its seq may be
// behind, and the cursor moves with it rather than advertising a seq the state
// no longer matches.
func TestSnapshotAfterStateLossRebaselines(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot([]acp.Unit{{ID: "u1", Status: acp.StatusDone}}, nil, nil, 100)
	waitSeq(t, h, "laptop", 100)
	fc.close()
	waitDisconnected(t, h, "laptop")

	// The connector lost its state dir and redials with no cursor.
	fc2 := dial(t, h, srv, "laptop")
	welcome := fc2.hello(testNode("laptop", acp.CapReport), nil)
	if welcome.Snapshot == nil || !*welcome.Snapshot {
		t.Fatal("a connector with no cursor must be asked for a snapshot")
	}
	fc2.snapshot([]acp.Unit{{ID: "u1", Status: acp.StatusIdle}}, nil, nil, 7)

	waitSeq(t, h, "laptop", 7)
	units := h.Units("laptop")
	if len(units) != 1 || units[0].Status != acp.StatusIdle {
		t.Fatalf("units = %+v, want the rebaselined state", units)
	}
	// The cursor moved with the state, so resume does not advertise 100.
	if got := h.Seq("laptop"); got != 7 {
		t.Fatalf("seq = %d, want 7; the old cursor outlived the state it described", got)
	}
}

func waitSeq(t *testing.T, h *Hub, nodeID string, want uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if h.Seq(nodeID) == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("seq = %d, want %d", h.Seq(nodeID), want)
}
