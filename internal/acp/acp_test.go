package acp

import (
	"encoding/json"
	"testing"
	"time"
)

func roundTrip(t *testing.T, f Frame) Frame {
	t.Helper()
	raw, err := json.Marshal(f)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var got Frame
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("validate after round trip: %v", err)
	}
	return got
}

func TestFrameRoundTrip(t *testing.T) {
	at := time.Date(2026, 12, 11, 13, 0, 0, 0, time.UTC)
	since := uint64(41)
	seq := uint64(42)

	node := Node{
		ID:           "laptop",
		Kind:         "dm",
		Label:        "Erik's laptop",
		Host:         "Eriks-Laptop",
		Capabilities: []Capability{CapReport, CapAnswer, CapMessage, CapSpawn, CapFocus},
		Meta:         map[string]any{"region": "eu"},
	}
	unit := Unit{ID: "w1p1", Label: "pi · my-agent-env", Status: StatusWorking, Detail: "running go test", Meta: map[string]any{"branch": "main"}}
	ask := Ask{
		ID:      "a1",
		Unit:    "w1p1",
		Title:   "Which base do we branch from?",
		Created: at,
		Questions: []Question{{
			Header:   "base",
			Question: "Which base do we branch from?",
			Options: []Option{
				{Label: "main", Description: "the default branch"},
				{Label: "release/0.5", Description: "the shipped line"},
			},
		}},
	}
	msg := Message{Seq: 41, Key: "lane/provision/w3", State: "blocked", Body: "token does not exist in the vault", At: at}

	event, err := NewEventFrame(seq, EventUnit, unit)
	if err != nil {
		t.Fatalf("event frame: %v", err)
	}
	gone, err := NewEventFrame(seq, EventGone, Gone{ID: "w1p1"})
	if err != nil {
		t.Fatalf("gone frame: %v", err)
	}

	cases := []struct {
		name string
		in   Frame
	}{
		{"hello", NewHelloFrame(Version, node, &since)},
		{"hello without since", NewHelloFrame(Version, node, nil)},
		{"welcome", NewWelcomeFrame("laptop", at, Limits{MaxFrameBytes: 1 << 20, PingIntervalMS: 30000, ReplayWindow: 512}, false)},
		{"snapshot", NewSnapshotFrame([]Unit{unit}, []Ask{ask}, []Message{msg}, seq)},
		{"event unit", event},
		{"event gone", gone},
		{"result ok", NewResultFrame("c1", true, "")},
		{"result refused", NewResultFrame("c2", false, "capability not declared: spawn")},
		{"command", NewCommandFrame(Command{ID: "c3", Action: ActionAnswer, Target: "a1", Args: json.RawMessage(`{"items":["main"]}`)})},
		{"ping", NewPingFrame("n1")},
		{"pong", NewPongFrame("n1")},
		{"ack", NewAckFrame(seq)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := roundTrip(t, tc.in)
			if got.Type != tc.in.Type {
				t.Fatalf("type = %q, want %q", got.Type, tc.in.Type)
			}
			if tc.in.Seq != nil && got.SeqValue() != *tc.in.Seq {
				t.Fatalf("seq = %d, want %d", got.SeqValue(), *tc.in.Seq)
			}
			if tc.in.OK != nil && (got.OK == nil || *got.OK != *tc.in.OK) {
				t.Fatalf("ok = %v, want %v", got.OK, *tc.in.OK)
			}
			if tc.in.Snapshot != nil && (got.Snapshot == nil || *got.Snapshot != *tc.in.Snapshot) {
				t.Fatalf("snapshot = %v, want %v", got.Snapshot, *tc.in.Snapshot)
			}
		})
	}

	// The objects themselves survive a round trip unchanged.
	raw, err := json.Marshal(node)
	if err != nil {
		t.Fatalf("marshal node: %v", err)
	}
	var gotNode Node
	if err := json.Unmarshal(raw, &gotNode); err != nil {
		t.Fatalf("unmarshal node: %v", err)
	}
	if gotNode.ID != node.ID || gotNode.Kind != node.Kind || len(gotNode.Capabilities) != len(node.Capabilities) {
		t.Fatalf("node round trip = %+v, want %+v", gotNode, node)
	}
	if !gotNode.HasCapability(CapSpawn) {
		t.Fatalf("node lost its spawn capability")
	}
}

func TestDecodeObject(t *testing.T) {
	unit := Unit{ID: "w1p1", Status: StatusBlocked}
	f, err := NewEventFrame(7, EventUnit, unit)
	if err != nil {
		t.Fatalf("event frame: %v", err)
	}
	obj, err := f.DecodeObject()
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	got, ok := obj.(Unit)
	if !ok {
		t.Fatalf("decoded %T, want acp.Unit", obj)
	}
	if got.ID != unit.ID || got.Status != unit.Status {
		t.Fatalf("decoded %+v, want %+v", got, unit)
	}

	bad := Frame{Type: FrameEvent, Kind: EventUnit, Object: json.RawMessage(`"not an object"`)}
	if _, err := bad.DecodeObject(); err == nil {
		t.Fatal("expected an error decoding a non-object unit")
	}
}

func TestStatusAndCapabilityValid(t *testing.T) {
	for _, s := range []Status{StatusIdle, StatusWorking, StatusBlocked, StatusDone, StatusError} {
		if !s.Valid() {
			t.Fatalf("%q should be valid", s)
		}
	}
	if Status("stale").Valid() {
		t.Fatal("stale is a bastion-side liveness mark, not a unit status")
	}
	for _, c := range []Capability{CapReport, CapAnswer, CapMessage, CapSpawn, CapFocus} {
		if !c.Valid() {
			t.Fatalf("%q should be valid", c)
		}
	}
	if Capability("teleport").Valid() {
		t.Fatal("teleport is not a capability")
	}
}

func TestActionCapability(t *testing.T) {
	want := map[Action]Capability{
		ActionAnswer:  CapAnswer,
		ActionMessage: CapMessage,
		ActionSpawn:   CapSpawn,
		ActionFocus:   CapFocus,
	}
	for action, capability := range want {
		got, err := action.Capability()
		if err != nil {
			t.Fatalf("%q: %v", action, err)
		}
		if got != capability {
			t.Fatalf("%q needs %q, got %q", action, capability, got)
		}
	}
	if _, err := Action("teleport").Capability(); err == nil {
		t.Fatal("expected an error for an unknown action")
	}
}

func TestParseVersion(t *testing.T) {
	major, err := ParseVersion(Version)
	if err != nil {
		t.Fatalf("parse %q: %v", Version, err)
	}
	if major != Major {
		t.Fatalf("major = %d, want %d", major, Major)
	}
	if _, err := ParseVersion("acp/2"); err != nil {
		t.Fatalf("acp/2 should parse: %v", err)
	}
	for _, bad := range []string{"", "acp", "acp/", "acp/x", "dm/1", "acp/-1"} {
		if _, err := ParseVersion(bad); err == nil {
			t.Fatalf("expected an error for %q", bad)
		}
	}
}

func TestValidateRejectsIncompleteFrames(t *testing.T) {
	cases := map[string]Frame{
		"hello without protocol": {Type: FrameHello, Node: &Node{ID: "n"}},
		"hello without node":     {Type: FrameHello, Protocol: Version},
		"event without seq":      {Type: FrameEvent, Kind: EventUnit, Object: json.RawMessage(`{"id":"u"}`)},
		"result without ok":      {Type: FrameResult, ID: "c1"},
		"command unknown action": {Type: FrameCommand, ID: "c1", Action: "teleport"},
		"unknown frame":          {Type: "telepathy"},
	}
	for name, f := range cases {
		if err := f.Validate(); err == nil {
			t.Fatalf("%s: expected an error", name)
		}
	}
}

// TestValidateUnitStatuses proves a unit's status is protocol data on both
// ingestion paths. A missing or unknown status must not be published as a known
// unit, and "stale" is a bastion-side liveness mark, not a status.
func TestValidateUnitStatuses(t *testing.T) {
	seq := uint64(1)
	for _, status := range []Status{"", "stale", "sleeping", StatusWorking} {
		unit := Unit{ID: "u1", Status: status}
		wantErr := !status.Valid()

		snapshot := Frame{Type: FrameSnapshot, Units: []Unit{unit}, Seq: &seq}
		if err := snapshot.Validate(); (err != nil) != wantErr {
			t.Fatalf("snapshot status %q: err = %v, want error = %v", status, err, wantErr)
		}

		event, err := NewEventFrame(seq, EventUnit, unit)
		if err != nil {
			t.Fatalf("build event: %v", err)
		}
		if err := event.Validate(); (err != nil) != wantErr {
			t.Fatalf("event status %q: err = %v, want error = %v", status, err, wantErr)
		}
	}

	// Other event kinds carry no unit and are unaffected.
	gone, err := NewEventFrame(seq, EventGone, Gone{ID: "u1"})
	if err != nil {
		t.Fatalf("build gone: %v", err)
	}
	if err := gone.Validate(); err != nil {
		t.Fatalf("gone event rejected: %v", err)
	}
}

// TestValidateRejectsMissingIDs proves an object without an id is refused on
// both ingestion paths. An id is the key the object is stored under, so a
// missing one would overwrite the empty-string entry and advance the cursor,
// after which a corrected retry at the same seq would look already applied.
func TestValidateRejectsMissingIDs(t *testing.T) {
	seq := uint64(1)

	snapshotUnit := Frame{Type: FrameSnapshot, Units: []Unit{{ID: "", Status: StatusWorking}}, Seq: &seq}
	if err := snapshotUnit.Validate(); err == nil {
		t.Fatal("a snapshot unit without an id was accepted")
	}
	snapshotAsk := Frame{Type: FrameSnapshot, Asks: []Ask{{ID: "", Title: "which base?"}}, Seq: &seq}
	if err := snapshotAsk.Validate(); err == nil {
		t.Fatal("a snapshot ask without an id was accepted")
	}

	for name, obj := range map[string]any{
		"unit":    Unit{ID: "", Status: StatusWorking},
		"ask":     Ask{ID: "", Title: "which base?"},
		"gone":    Gone{ID: ""},
	} {
		kind := map[string]EventKind{"unit": EventUnit, "ask": EventAsk, "gone": EventGone}[name]
		f, err := NewEventFrame(seq, kind, obj)
		if err != nil {
			t.Fatalf("%s: build event: %v", name, err)
		}
		if err := f.Validate(); err == nil {
			t.Fatalf("a %s event without an id was accepted", name)
		}
	}

	// A message carries its seq, not an id, and is unaffected.
	msg, err := NewEventFrame(seq, EventMessage, Message{Seq: seq, Key: "k", Body: "b"})
	if err != nil {
		t.Fatalf("build message event: %v", err)
	}
	if err := msg.Validate(); err != nil {
		t.Fatalf("a message event was rejected: %v", err)
	}
}

// TestMessageSeqRequired proves a message's seq is protocol data on both
// decoding paths. A message without one, or with a null one, would decode as
// Seq 0: two such events at different envelope sequences would both advance the
// cursor while the second replaced the first, and a corrected retry would then
// look already applied. An explicit zero is still a valid seq.
func TestMessageSeqRequired(t *testing.T) {
	for name, raw := range map[string]string{
		"missing": `{"key":"k","body":"b"}`,
		"null":    `{"seq":null,"key":"k","body":"b"}`,
	} {
		var m Message
		if err := json.Unmarshal([]byte(raw), &m); err == nil {
			t.Fatalf("%s seq: decoded %+v, want an error", name, m)
		}

		// The event path.
		event := Frame{Type: FrameEvent, Kind: EventMessage, Object: json.RawMessage(raw)}
		if _, err := event.DecodeObject(); err == nil {
			t.Fatalf("%s seq: a message event decoded", name)
		}

		// The snapshot path.
		snapshot := Frame{
			Type:     FrameSnapshot,
			Seq:      new(uint64),
			Messages: []Message{{}},
		}
		rawSnapshot := `{"type":"snapshot","seq":9,"messages":[` + raw + `]}`
		if err := json.Unmarshal([]byte(rawSnapshot), &snapshot); err == nil {
			t.Fatalf("%s seq: a snapshot carrying the message decoded", name)
		}
	}

	// An explicit zero is present, so it is accepted.
	var zero Message
	if err := json.Unmarshal([]byte(`{"seq":0,"key":"k","body":"b"}`), &zero); err != nil {
		t.Fatalf("an explicit seq 0 was rejected: %v", err)
	}
	if zero.Seq != 0 {
		t.Fatalf("seq = %d, want 0", zero.Seq)
	}
}

// TestValidateResultCorrelation proves the two legitimate id-less cases and the
// one that is not. A handshake refusal happens before a command exists, so it
// has no id; a successful result without one cannot be correlated and is
// malformed.
func TestValidateResultCorrelation(t *testing.T) {
	cases := []struct {
		name    string
		frame   Frame
		wantErr bool
	}{
		{"command outcome ok", NewResultFrame("c1", true, ""), false},
		{"command outcome refused", NewResultFrame("c1", false, "no"), false},
		{"handshake refusal", NewResultFrame("", false, "unsupported protocol"), false},
		{"successful result without id", NewResultFrame("", true, ""), true},
		{"id-less failure without an error", NewResultFrame("", false, ""), true},
	}
	for _, tc := range cases {
		err := tc.frame.Validate()
		if (err != nil) != tc.wantErr {
			t.Fatalf("%s: err = %v, want error = %v", tc.name, err, tc.wantErr)
		}
	}
}
