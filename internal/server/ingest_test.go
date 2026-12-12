package server

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/kirre-bylund/bastion/internal/acp"
)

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
