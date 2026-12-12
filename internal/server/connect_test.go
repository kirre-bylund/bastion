package server

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kirre-bylund/bastion/internal/acp"
)

func testNode(id string, caps ...acp.Capability) acp.Node {
	return acp.Node{ID: id, Kind: "test", Label: id, Capabilities: caps}
}

func waitDisconnected(t *testing.T, h *Hub, nodeID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if !h.Connected(nodeID) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("node %q never disconnected", nodeID)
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

func TestHandshakeAndSnapshot(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")

	welcome := fc.hello(testNode("laptop", acp.CapReport), nil)
	if welcome.NodeID != "laptop" {
		t.Fatalf("welcome node_id = %q, want laptop", welcome.NodeID)
	}
	if welcome.Snapshot == nil || !*welcome.Snapshot {
		t.Fatal("a fresh connect must ask for a snapshot")
	}
	if welcome.Limits == nil || welcome.Limits.PingIntervalMS != 30000 {
		t.Fatalf("limits = %+v, want a 30s ping interval", welcome.Limits)
	}

	fc.snapshot(
		[]acp.Unit{{ID: "w1p1", Status: acp.StatusWorking, Detail: "running go test"}},
		nil, nil, 1,
	)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if units := h.Units("laptop"); len(units) == 1 && units[0].Status == acp.StatusWorking {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("units = %+v, want one working unit", h.Units("laptop"))
}

func TestTokenAuth(t *testing.T) {
	h, srv := newTestServer(t, Config{})

	// No token at all.
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/connect"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, _, err := dialRaw(ctx, url, ""); err == nil {
		t.Fatal("expected a refusal without a token")
	}

	// A token for another node cannot claim this node's identity.
	token, err := h.Tokens().Mint("laptop")
	if err != nil {
		t.Fatalf("mint: %v", err)
	}
	fc := dialWithToken(t, srv, "laptop", token)
	if err := fc.send(acp.NewHelloFrame(acp.Version, testNode("desktop", acp.CapReport), nil)); err != nil {
		t.Fatalf("send hello: %v", err)
	}
	result := fc.waitFor(acp.FrameResult)
	if result.OK == nil || *result.OK {
		t.Fatalf("result = %+v, want ok=false", result)
	}
	if !strings.Contains(result.Error, "desktop") {
		t.Fatalf("error %q must name the node the hello claimed", result.Error)
	}
}

func TestTokenStore(t *testing.T) {
	store := NewTokenStore()

	token, err := store.Mint("laptop")
	if err != nil {
		t.Fatalf("mint: %v", err)
	}
	if got, ok := store.Node(token); !ok || got != "laptop" {
		t.Fatalf("Node(%q) = %q, %v; want laptop, true", token, got, ok)
	}

	// Minting again invalidates the old token: a node has one token at a time.
	second, err := store.Mint("laptop")
	if err != nil {
		t.Fatalf("mint again: %v", err)
	}
	if _, ok := store.Node(token); ok {
		t.Fatal("the old token still resolves after a re-mint")
	}
	if got, ok := store.Node(second); !ok || got != "laptop" {
		t.Fatalf("Node(second) = %q, %v; want laptop, true", got, ok)
	}

	store.Revoke("laptop")
	if _, ok := store.Node(second); ok {
		t.Fatal("the token still resolves after revoke")
	}

	if _, err := store.Mint(""); err == nil {
		t.Fatal("expected an error minting for an empty node id")
	}
}

// TestUnknownProtocolMajorRefused is the acceptance test for version
// negotiation: an unknown major is refused and the version seen is named.
func TestUnknownProtocolMajorRefused(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")

	if err := fc.send(acp.NewHelloFrame("acp/2", testNode("laptop", acp.CapReport), nil)); err != nil {
		t.Fatalf("send hello: %v", err)
	}
	result := fc.waitFor(acp.FrameResult)
	if result.OK == nil || *result.OK {
		t.Fatalf("result = %+v, want ok=false", result)
	}
	if !strings.Contains(result.Error, "acp/2") {
		t.Fatalf("error %q must name the version seen", result.Error)
	}
	if !strings.Contains(result.Error, "acp/1") {
		t.Fatalf("error %q must name the version spoken", result.Error)
	}
	if welcome := fc.framesOf(acp.FrameWelcome); len(welcome) != 0 {
		t.Fatalf("welcomed a connector speaking an unknown major: %+v", welcome)
	}
}

func TestMalformedProtocolRefused(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")

	if err := fc.send(acp.NewHelloFrame("dm/1", testNode("laptop", acp.CapReport), nil)); err != nil {
		t.Fatalf("send hello: %v", err)
	}
	result := fc.waitFor(acp.FrameResult)
	if result.OK == nil || *result.OK {
		t.Fatalf("result = %+v, want ok=false", result)
	}
	if !strings.Contains(result.Error, "dm/1") {
		t.Fatalf("error %q must name the protocol seen", result.Error)
	}
}

func TestPingIsSent(t *testing.T) {
	h, srv := newTestServer(t, Config{PingInterval: 30 * time.Millisecond})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(fc.framesOf(acp.FramePing)) > 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no ping was sent")
}

// TestStaleAfterTwoMissedPings proves a silent connector is marked stale and its
// units show as unknown, never as working.
func TestStaleAfterTwoMissedPings(t *testing.T) {
	h, srv := newTestServer(t, Config{PingInterval: 40 * time.Millisecond})
	fc := dial(t, h, srv, "laptop")
	fc.mu.Lock()
	fc.autoPong = false
	fc.mu.Unlock()

	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot([]acp.Unit{{ID: "w1p1", Status: acp.StatusWorking}}, nil, nil, 1)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if h.Stale("laptop") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !h.Stale("laptop") {
		t.Fatal("node was not marked stale after two missed pings")
	}

	units := h.Units("laptop")
	if len(units) != 1 {
		t.Fatalf("units = %+v, want one", units)
	}
	if !units[0].Unknown {
		t.Fatal("a stale node's unit must be unknown")
	}
	if units[0].Status == acp.StatusWorking {
		t.Fatal("a stale node's unit must never show as working")
	}

	// A pong clears it.
	fc.mu.Lock()
	fc.autoPong = true
	fc.mu.Unlock()
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if !h.Stale("laptop") {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("node stayed stale after answering a ping")
}

func TestReconnectReplacesConnection(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	first := dial(t, h, srv, "laptop")
	first.hello(testNode("laptop", acp.CapReport, acp.CapFocus), nil)

	second := dial(t, h, srv, "laptop")
	second.hello(testNode("laptop", acp.CapReport, acp.CapFocus), nil)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if h.Connected("laptop") {
			// The second connection is the live one; a command reaches it.
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			go func() {
				cmd := second.waitForCommand()
				second.result(cmd.ID, true, "")
			}()
			_, err := h.SendCommand(ctx, "laptop", acp.Command{ID: "c1", Action: acp.ActionFocus, Target: "w1p1"})
			cancel()
			if err == nil {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the replacement connection never became live")
}

// TestKindIsOpaque proves the hub treats node.kind as free text: two nodes with
// different kinds behave identically, and an unknown kind is not special-cased.
// If bastion ever branches on kind, this test is where the leak shows.
func TestKindIsOpaque(t *testing.T) {
	h, srv := newTestServer(t, Config{})

	for _, kind := range []string{"dm", "claude", "codex", "ci", "something-new"} {
		nodeID := "n-" + kind
		fc := dial(t, h, srv, nodeID)
		node := testNode(nodeID, acp.CapReport, acp.CapFocus)
		node.Kind = kind
		fc.hello(node, nil)
		fc.snapshot([]acp.Unit{{ID: "u1", Status: acp.StatusWorking}}, nil, nil, 1)

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if len(h.Units(nodeID)) == 1 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		units := h.Units(nodeID)
		if len(units) != 1 || units[0].Status != acp.StatusWorking {
			t.Fatalf("kind %q: units = %+v, want one working unit", kind, units)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		go func() {
			cmd := fc.waitForCommand()
			fc.result(cmd.ID, true, "")
		}()
		if _, err := h.SendCommand(ctx, nodeID, acp.Command{ID: "c-" + kind, Action: acp.ActionFocus, Target: "u1"}); err != nil {
			cancel()
			t.Fatalf("kind %q: focus refused: %v", kind, err)
		}
		cancel()
	}
}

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

// TestOutstandingPingsBounded is the acceptance test for heartbeat bookkeeping.
// A connector that reads pings but never answers them must not grow the
// outstanding set without bound, and a pong older than the retained window must
// not clear stale.
//
// The ping loop keeps pinging after a node goes stale â€” that is deliberate, so
// a returning connector can recover. It is also exactly when the set would grow
// unbounded, so the check runs past the stale mark rather than stopping at it.
func TestOutstandingPingsBounded(t *testing.T) {
	h, srv := newTestServer(t, Config{PingInterval: 10 * time.Millisecond})
	fc := dial(t, h, srv, "laptop")
	fc.mu.Lock()
	fc.autoPong = false
	fc.mu.Unlock()
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot([]acp.Unit{{ID: "w1p1", Status: acp.StatusWorking}}, nil, nil, 1)
	waitUnits(t, h, "laptop", 1)

	peak := 0
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		h.mu.Lock()
		n := h.nodes["laptop"]
		h.mu.Unlock()
		if n == nil {
			t.Fatal("node went away")
		}
		n.mu.Lock()
		size := len(n.outstanding)
		n.mu.Unlock()
		if size > peak {
			peak = size
		}
		if peak > outstandingPings {
			t.Fatalf("outstanding set grew to %d, want at most %d", peak, outstandingPings)
		}
		time.Sleep(5 * time.Millisecond)
	}

	// The loop must have ticked many times without the set growing.
	if peak < 2 {
		t.Fatalf("peak outstanding = %d: the ping loop never ran, so the bound was not exercised", peak)
	}
	if !h.Stale("laptop") {
		t.Fatal("node never went stale with every ping unanswered")
	}

	// A pong for a ping evicted from the window must not revive the node. Ping
	// 1 is far outside the retained window by now.
	_ = fc.send(acp.NewPongFrame(pingNonce("laptop", 1)))
	time.Sleep(40 * time.Millisecond)
	if !h.Stale("laptop") {
		t.Fatal("a pong for an evicted ping cleared stale")
	}
}
