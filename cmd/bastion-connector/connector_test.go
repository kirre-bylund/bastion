package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/kirre-bylund/bastion/internal/acp"
)

// TestMapStatusIsTotal: dm reports the agent's own word, which is not the
// protocol's vocabulary. Every word maps to one of the five statuses, and an
// unknown word becomes idle rather than inventing a sixth.
func TestMapStatusIsTotal(t *testing.T) {
	cases := map[string]acp.Status{
		"working":  acp.StatusWorking,
		"blocked":  acp.StatusBlocked,
		"done":     acp.StatusDone,
		"error":    acp.StatusError,
		"idle":     acp.StatusIdle,
		"":         acp.StatusIdle,
		"unknown":  acp.StatusIdle,
		"WORKING":  acp.StatusWorking,
		"nonsense": acp.StatusIdle,
	}
	for in, want := range cases {
		if got := mapStatus(in); got != want {
			t.Errorf("mapStatus(%q) = %q, want %q", in, got, want)
		}
	}
	// dm's status word is trimmed before it is matched, so a padded word is the
	// same word.
	if got := mapStatus("  working  "); got != acp.StatusWorking {
		t.Errorf("mapStatus with padding = %q, want working", got)
	}
}

// TestUnitsMapPanes: a pane is the unit, and the fields a UI needs ride in meta
// rather than in the protocol.
func TestUnitsMapPanes(t *testing.T) {
	reply := `{"snapshot":{"session":"main","all":[
		{"id":"w1p1","status":"working","agent":true,"cwd":"/src/x","branch":"main",
		 "dirty":true,"added":3,"deleted":1,"workspaceName":"main","windowName":"x","focus":true},
		{"id":"w1p2","status":"unknown"}
	]}}`
	d := stubDMReply(t, reply)
	units, err := d.units(context.Background())
	if err != nil {
		t.Fatalf("units: %v", err)
	}
	if len(units) != 2 {
		t.Fatalf("units = %d, want 2", len(units))
	}
	first := units[0]
	if first.ID != "w1p1" || first.Status != acp.StatusWorking {
		t.Fatalf("first unit = %+v", first)
	}
	if first.Label != "x" {
		t.Errorf("label = %q, want the window name", first.Label)
	}
	if first.Meta["cwd"] != "/src/x" || first.Meta["branch"] != "main" {
		t.Errorf("meta = %v, want cwd and branch", first.Meta)
	}
	if first.Meta["dirty"] != true || first.Meta["added"] != 3 {
		t.Errorf("meta = %v, want the dirty counts", first.Meta)
	}
	if units[1].Status != acp.StatusIdle {
		t.Errorf("unknown status = %q, want idle", units[1].Status)
	}
}

// TestAsksCarryTheirQuestions: dm's ask list has no state field — an ask is in
// the list while it is open — so presence is the state. The questions and
// options must survive, because a client cannot render a decision, or derive
// the indexes an answer needs, from a title alone.
func TestAsksCarryTheirQuestions(t *testing.T) {
	reply := `{"asks":[
		{"id":"a1","pane":"w1p1","toolCallId":"toolu_1","at":"2026-12-14T10:00:00Z",
		 "questions":[
			{"header":"Base branch","question":"Which base?","options":[
				{"label":"main","description":"the trunk"},
				{"label":"release","description":"the cut"}]},
			{"header":"Notes","question":"Anything else?","multiSelect":true,"options":[]}
		 ]},
		{"id":"a2","pane":"w1p1","toolCallId":"toolu_2","at":"2026-12-14T10:01:00Z",
		 "questions":[{"header":"Done","question":"ok?","options":[]}],
		 "answer":{"at":"2026-12-14T10:02:00Z"}}
	]}`
	d := stubDMReply(t, reply)
	asks, err := d.asks(context.Background())
	if err != nil {
		t.Fatalf("asks: %v", err)
	}
	if len(asks) != 1 {
		t.Fatalf("asks = %d, want only the unanswered one", len(asks))
	}
	a := asks[0]
	if a.ID != "a1" || a.Unit != "w1p1" {
		t.Fatalf("ask = %+v", a)
	}
	if a.Title != "Base branch" {
		t.Errorf("title = %q, want the first question's header", a.Title)
	}
	if a.Created.IsZero() {
		t.Error("the created time was dropped")
	}
	if len(a.Questions) != 2 {
		t.Fatalf("questions = %d, want 2", len(a.Questions))
	}
	if a.Questions[0].Question != "Which base?" {
		t.Errorf("question text = %q", a.Questions[0].Question)
	}
	if len(a.Questions[0].Options) != 2 {
		t.Fatalf("options = %d, want 2", len(a.Questions[0].Options))
	}
	if a.Questions[0].Options[1].Label != "release" {
		t.Errorf("option = %+v", a.Questions[0].Options[1])
	}
	if a.Questions[0].Options[1].Description != "the cut" {
		t.Errorf("option description = %q", a.Questions[0].Options[1].Description)
	}
	if !a.Questions[1].Multi {
		t.Error("multi-select was dropped")
	}
}

// TestAskTitleFallsBack: an ask with no header still needs a one-line title.
func TestAskTitleFallsBack(t *testing.T) {
	cases := []struct {
		name string
		qs   []question
		tool string
		want string
	}{
		{"header", []question{{Header: "Base"}}, "toolu_1", "Base"},
		{"question", []question{{Question: "Which base?\nmore detail"}}, "toolu_1", "Which base?"},
		{"tool", nil, "toolu_1", "toolu_1"},
		{"nothing", nil, "", "question"},
	}
	for _, c := range cases {
		if got := askTitle(c.qs, c.tool); got != c.want {
			t.Errorf("%s: askTitle = %q, want %q", c.name, got, c.want)
		}
	}
}

// TestMessagesMapTheBox: the box entry is the message, and its seq is the
// cursor.
func TestMessagesMapTheBox(t *testing.T) {
	reply := `{"entries":[
		{"seq":7,"key":"lane/x","state":"blocked","msg":"needs a token","at":"2026-12-14T10:08:50Z"},
		{"seq":8,"key":"lane/y","state":"done","msg":"landed","at":"not a time"}
	]}`
	d := stubDMReply(t, reply)
	msgs, err := d.messages(context.Background())
	if err != nil {
		t.Fatalf("messages: %v", err)
	}
	if len(msgs) != 2 {
		t.Fatalf("messages = %d, want 2", len(msgs))
	}
	if msgs[0].Seq != 7 || msgs[0].Key != "lane/x" || msgs[0].Body != "needs a token" {
		t.Fatalf("first message = %+v", msgs[0])
	}
	if msgs[0].At.IsZero() {
		t.Error("the timestamp was dropped")
	}
	// A message with an unreadable clock is still a message: dropping it would
	// lose the entry.
	if !msgs[1].At.IsZero() {
		t.Errorf("at = %v, want the zero time for garbage", msgs[1].At)
	}
}

// TestCursorRoundTrip: the cursor is the resume point, so it must survive a
// restart. A missing file is zero, which asks for a snapshot.
func TestCursorRoundTrip(t *testing.T) {
	dir := t.TempDir()
	c := &connector{cfg: config{stateDir: dir}}

	c.loadCursor()
	if c.cursor != 0 {
		t.Fatalf("cursor on a fresh dir = %d, want 0", c.cursor)
	}

	c.cursor = 42
	c.saveCursor()

	next := &connector{cfg: config{stateDir: dir}}
	next.loadCursor()
	if next.cursor != 42 {
		t.Fatalf("cursor after reload = %d, want 42", next.cursor)
	}
}

// TestCursorIgnoresGarbage: a corrupt cursor is zero, not a wrong resume point.
// Resuming from a wrong cursor would replay onto state this connector does not
// have.
func TestCursorIgnoresGarbage(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "cursor"), []byte("not a number"), 0o600); err != nil {
		t.Fatal(err)
	}
	c := &connector{cfg: config{stateDir: dir}}
	c.loadCursor()
	if c.cursor != 0 {
		t.Fatalf("cursor = %d, want 0 for garbage", c.cursor)
	}
}

// TestResolveConfigRefusesIncomplete: a config that cannot connect is refused
// at startup, not at the first dial.
func TestResolveConfigRefusesIncomplete(t *testing.T) {
	t.Setenv("BASTION_ADDR", "")
	t.Setenv("BASTION_TOKEN", "")
	t.Setenv("BASTION_NODE", "")
	t.Setenv("DM_SESSION", "")
	t.Setenv("DM_PLUGIN_STATE_DIR", "")

	if _, err := resolveConfig("", "", "", "", ""); err == nil {
		t.Fatal("an empty config was accepted")
	}
	if _, err := resolveConfig("wss://x", "", "", "", "/tmp/s"); err == nil {
		t.Fatal("a config with no token was accepted")
	}
	if _, err := resolveConfig("wss://x", "t", "", "", ""); err == nil {
		t.Fatal("a config with no state dir was accepted")
	}
	cfg, err := resolveConfig("wss://x", "t", "node", "main", "/tmp/s")
	if err != nil {
		t.Fatalf("a complete config was refused: %v", err)
	}
	if cfg.nodeID != "node" || cfg.addr != "wss://x" || cfg.session != "main" {
		t.Fatalf("cfg = %+v", cfg)
	}
}

// TestNodeIDAndSessionAreSeparate: the node id names this connector to bastion,
// the session names the dm session it reports on. Conflating them made dm
// create a second, empty session named after the node, so the connector
// reported a phantom session while the real one went unwatched.
func TestNodeIDAndSessionAreSeparate(t *testing.T) {
	t.Setenv("BASTION_ADDR", "wss://x")
	t.Setenv("BASTION_TOKEN", "t")
	t.Setenv("BASTION_NODE", "laptop")
	t.Setenv("DM_SESSION", "main")
	t.Setenv("DM_PLUGIN_STATE_DIR", "/tmp/s")

	cfg, err := resolveConfig("", "", "", "", "")
	if err != nil {
		t.Fatalf("resolveConfig: %v", err)
	}
	if cfg.nodeID != "laptop" {
		t.Errorf("nodeID = %q, want laptop", cfg.nodeID)
	}
	if cfg.session != "main" {
		t.Errorf("session = %q, want main", cfg.session)
	}
	if c := newConnector(cfg); c.dm.session != "main" {
		t.Errorf("the adapter reports session %q, want main", c.dm.session)
	}
}

// stubDMReply writes a fake dm binary that prints reply for any invocation, and
// returns an adapter pointed at it.
func stubDMReply(t *testing.T, reply string) *dm {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "dm")
	script := "#!/bin/sh\ncat <<'EOF'\n" + reply + "\nEOF\n"
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return newDM(path, "")
}

// TestUnitReadsOnePane: the event lane re-reads the pane that changed rather
// than reconstructing it from the entry.
func TestUnitReadsOnePane(t *testing.T) {
	reply := `{"snapshot":{"all":[{"id":"w1p1","status":"working"},{"id":"w1p2","status":"done"}]}}`
	d := stubDMReply(t, reply)
	u, err := d.unit(context.Background(), "w1p2")
	if err != nil {
		t.Fatalf("unit: %v", err)
	}
	if u.ID != "w1p2" || u.Status != acp.StatusDone {
		t.Fatalf("unit = %+v", u)
	}
	if _, err := d.unit(context.Background(), "nope"); err == nil {
		t.Fatal("a missing pane was accepted")
	}
}

// TestSnapshotFrameIsValid: the frame the connector builds must pass the
// protocol's own validation, or bastion refuses it.
func TestSnapshotFrameIsValid(t *testing.T) {
	f := acp.NewSnapshotFrame(
		[]acp.Unit{{ID: "w1p1", Status: acp.StatusWorking}},
		nil, nil, 0,
	)
	if err := f.Validate(); err != nil {
		t.Fatalf("snapshot frame: %v", err)
	}
	raw, err := json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	var back acp.Frame
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if back.Type != acp.FrameSnapshot || len(back.Units) != 1 {
		t.Fatalf("round trip = %+v", back)
	}
}
