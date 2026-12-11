package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/kirre-bylund/bastion/internal/acp"
)

func testNode(id string, caps ...acp.Capability) acp.Node {
	return acp.Node{ID: id, Kind: "test", Label: id, Capabilities: caps}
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

func TestEventIngestAndAck(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport), nil)
	fc.snapshot(nil, nil, nil, 0)

	fc.event(1, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusBlocked, Detail: "waiting on a token"})
	fc.event(2, acp.EventAsk, acp.Ask{ID: "a1", Unit: "w1p1", Title: "Which base?"})
	fc.event(3, acp.EventMessage, acp.Message{Seq: 3, Key: "lane/provision/w3", Body: "token missing"})

	if got := h.Seq("laptop"); got != 3 {
		t.Fatalf("seq = %d, want 3", got)
	}
	if units := h.Units("laptop"); len(units) != 1 || units[0].Status != acp.StatusBlocked {
		t.Fatalf("units = %+v, want one blocked unit", units)
	}
	if asks := h.Asks("laptop"); len(asks) != 1 || asks[0].ID != "a1" {
		t.Fatalf("asks = %+v, want a1", asks)
	}
	if msgs := h.Messages("laptop"); len(msgs) != 1 || msgs[0].Seq != 3 {
		t.Fatalf("messages = %+v, want seq 3", msgs)
	}

	fc.event(4, acp.EventGone, acp.Gone{ID: "w1p1"})
	if units := h.Units("laptop"); len(units) != 0 {
		t.Fatalf("units = %+v, want none after gone", units)
	}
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

// TestUndeclaredCapabilityRefused is the acceptance test for the capability
// guard: a command the connector did not declare is refused with a correlated
// result carrying ok=false and an error naming the capability, and it never
// reaches the wire.
func TestUndeclaredCapabilityRefused(t *testing.T) {
	h, srv := newTestServer(t, Config{})
	fc := dial(t, h, srv, "laptop")
	fc.hello(testNode("laptop", acp.CapReport, acp.CapAnswer), nil)
	fc.snapshot(nil, nil, nil, 0)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	refusal, err := h.SendCommand(ctx, "laptop", acp.Command{ID: "c1", Action: acp.ActionSpawn})
	if err == nil {
		t.Fatal("expected a refusal for an undeclared capability")
	}
	if !strings.Contains(err.Error(), "spawn") {
		t.Fatalf("error %q must name the capability", err)
	}
	if !strings.Contains(err.Error(), "did not declare") {
		t.Fatalf("error %q must say the capability was not declared", err)
	}

	// The refusal is a real frame, not an empty one: it correlates to the
	// command by id and is a failure with an error.
	if refusal.Type != acp.FrameResult {
		t.Fatalf("refusal type = %q, want %q", refusal.Type, acp.FrameResult)
	}
	if refusal.ID != "c1" {
		t.Fatalf("refusal id = %q, want the command's id %q", refusal.ID, "c1")
	}
	if refusal.OK == nil || *refusal.OK {
		t.Fatalf("refusal ok = %v, want false", refusal.OK)
	}
	if !strings.Contains(refusal.Error, "spawn") {
		t.Fatalf("refusal error %q must name the capability", refusal.Error)
	}
	if err := refusal.Validate(); err != nil {
		t.Fatalf("the refusal is not a valid frame: %v", err)
	}

	// Nothing reached the wire: the guard is before dispatch, not after.
	if cmds := fc.framesOf(acp.FrameCommand); len(cmds) != 0 {
		t.Fatalf("sent %d commands, want none", len(cmds))
	}

	// A declared capability does reach the wire and round-trips a result.
	go func() {
		cmd := fc.waitForCommand()
		fc.result(cmd.ID, true, "")
	}()
	result, err := h.SendCommand(ctx, "laptop", acp.Command{ID: "c2", Action: acp.ActionAnswer, Target: "a1"})
	if err != nil {
		t.Fatalf("declared capability refused: %v", err)
	}
	if result.OK == nil || !*result.OK {
		t.Fatalf("result = %+v, want ok", result)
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

func seqsOf(frames []acp.Frame) []uint64 {
	out := make([]uint64, 0, len(frames))
	for _, f := range frames {
		out = append(out, f.SeqValue())
	}
	return out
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
