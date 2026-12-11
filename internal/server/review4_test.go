package server

import (
	"testing"
	"time"

	"github.com/kirre-bylund/bastion/internal/acp"
)

// TestOutstandingPingsBounded is the acceptance test for heartbeat bookkeeping.
// A connector that reads pings but never answers them must not grow the
// outstanding set without bound, and a pong older than the retained window must
// not clear stale.
//
// The ping loop keeps pinging after a node goes stale — that is deliberate, so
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