package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kirre-bylund/bastion/internal/acp"
	"github.com/kirre-bylund/bastion/internal/server"
)

// stubDM writes a fake dm binary that answers the three reads the connector
// makes, and returns its path.
//
// The patterns are anchored at the start of the argument list. An unanchored
// `*"list --json"*` also matches `ask list --json` and `msg list --json`, so
// every read would receive the pane list and decode empty asks and messages
// instead of its own fixture.
func stubDM(t *testing.T, list, asks, msgs string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "dm")
	script := `#!/bin/sh
case "$*" in
  "list --json"*) cat <<'EOF'
` + list + `
EOF
  ;;
  "ask list --json"*) cat <<'EOF'
` + asks + `
EOF
  ;;
  "msg list --json"*) cat <<'EOF'
` + msgs + `
EOF
  ;;
  *) echo '{}' ;;
esac
`
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

// startBastion runs a real hub and returns it with its WebSocket URL.
func startBastion(t *testing.T, cfg server.Config) (*server.Hub, string) {
	t.Helper()
	hub := server.New(cfg)
	srv := httptest.NewServer(hub.Handler())
	t.Cleanup(srv.Close)
	return hub, "ws" + strings.TrimPrefix(srv.URL, "http")
}

// TestConnectorAgainstRealBastion is the walking skeleton end to end: a real
// bastion, a real WebSocket, a real handshake, and a real snapshot landing in
// the hub.
//
// This is the test 0003 asked for before anything was built on top: prove the
// outbound model works.
func TestConnectorAgainstRealBastion(t *testing.T) {
	hub, url := startBastion(t, server.Config{PingInterval: time.Hour, Now: time.Now})
	token, err := hub.Tokens().Mint("laptop")
	if err != nil {
		t.Fatal(err)
	}

	dmPath := stubDM(t,
		`{"snapshot":{"all":[{"id":"w1p1","status":"working","cwd":"/src/x","branch":"main"}]}}`,
		`{"asks":[]}`,
		`{"entries":[]}`,
	)

	cfg := config{addr: url, token: token, nodeID: "laptop", stateDir: t.TempDir()}
	c := newConnector(cfg)
	c.dm = newDM(dmPath, "")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.runOnce(ctx); err != nil {
		t.Fatalf("runOnce: %v", err)
	}

	units := hub.Units("laptop")
	if len(units) != 1 {
		t.Fatalf("units = %+v, want one", units)
	}
	if units[0].ID != "w1p1" {
		t.Fatalf("unit = %+v", units[0])
	}
	if units[0].Meta["branch"] != "main" {
		t.Fatalf("meta = %v, want the branch", units[0].Meta)
	}
	// The snapshot landed, and the unit is unknown because the connection has
	// closed. That is the stale rule doing its job: a unit is never shown as
	// working on the strength of a dead connection.
	if !units[0].Unknown {
		t.Fatal("a unit from a closed connection is shown as known")
	}
}

// TestConnectorResumesWithoutSnapshot: a connector holding a cursor must not
// send a snapshot, because bastion replays from the cursor instead.
func TestConnectorResumesWithoutSnapshot(t *testing.T) {
	hub, url := startBastion(t, server.Config{PingInterval: time.Hour, Now: time.Now})
	token, err := hub.Tokens().Mint("laptop")
	if err != nil {
		t.Fatal(err)
	}
	dmPath := stubDM(t, `{"snapshot":{"all":[{"id":"w1p1","status":"working"}]}}`, `{"asks":[]}`, `{"entries":[]}`)
	cfg := config{addr: url, token: token, nodeID: "laptop", stateDir: t.TempDir()}

	// First connect: no cursor, so bastion asks for a snapshot.
	first := newConnector(cfg)
	first.dm = newDM(dmPath, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := first.runOnce(ctx); err != nil {
		t.Fatalf("first runOnce: %v", err)
	}

	// Deliver one event so the hub holds a seq the connector can resume from.
	// A cursor of 0 is not a resume: it is indistinguishable from a fresh
	// connect, and bastion asks for a snapshot.
	ws, err := first.dial(ctx)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if err := first.handshake(ctx, ws); err != nil {
		t.Fatalf("handshake: %v", err)
	}
	if err := first.sendEvent(ctx, ws, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusWorking}); err != nil {
		t.Fatalf("sendEvent: %v", err)
	}
	_ = ws.CloseNow()

	if first.cursor != 1 {
		t.Fatalf("cursor = %d, want 1", first.cursor)
	}

	// A second connector reads the cursor from disk and resumes.
	second := newConnector(cfg)
	second.dm = newDM(dmPath, "")
	if second.cursor != 1 {
		t.Fatalf("cursor after reload = %d, want 1", second.cursor)
	}

	// Read the welcome directly so the test asserts what bastion asked for
	// rather than inferring it from the absence of a snapshot.
	ws2, err := second.dial(ctx)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = ws2.CloseNow() }()

	node := acp.Node{ID: "laptop", Kind: "dm", Capabilities: []acp.Capability{acp.CapReport}}
	since := second.cursor
	if err := writeFrame(ctx, ws2, acp.NewHelloFrame(acp.Version, node, &since)); err != nil {
		t.Fatalf("hello: %v", err)
	}
	f, err := readFrame(ctx, ws2)
	if err != nil {
		t.Fatalf("welcome: %v", err)
	}
	if f.Type != acp.FrameWelcome {
		t.Fatalf("frame = %q, want welcome", f.Type)
	}
	if f.Snapshot == nil {
		t.Fatal("welcome carried no snapshot flag")
	}
	if *f.Snapshot {
		t.Fatal("bastion asked for a snapshot despite a held cursor")
	}
	// Nothing replays, because the cursor is the last event the connector
	// delivered: a resume from 1 has nothing after it to send. The point of the
	// test is that bastion kept the state and asked for no snapshot.
	if replayed := hub.Replayed("laptop"); len(replayed) != 0 {
		t.Fatalf("replayed = %v, want nothing after the cursor", replayed)
	}
	if units := hub.Units("laptop"); len(units) != 1 || units[0].ID != "w1p1" {
		t.Fatalf("units = %+v, want the state kept across the reconnect", units)
	}
}

// TestConnectorRefusesBadToken: a bad token is refused at the HTTP layer, so
// the connector never reaches the handshake.
func TestConnectorRefusesBadToken(t *testing.T) {
	_, url := startBastion(t, server.Config{PingInterval: time.Hour, Now: time.Now})
	c := newConnector(config{addr: url, token: "not-a-real-token", nodeID: "laptop", stateDir: t.TempDir()})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.runOnce(ctx); err == nil {
		t.Fatal("a bad token was accepted")
	}
}

// TestConnectorAnswersPing: the read loop must answer a ping, or bastion marks
// the node stale and its units unknown.
func TestConnectorAnswersPing(t *testing.T) {
	hub, url := startBastion(t, server.Config{PingInterval: 50 * time.Millisecond, Now: time.Now})
	token, err := hub.Tokens().Mint("laptop")
	if err != nil {
		t.Fatal(err)
	}
	dmPath := stubDM(t, `{"snapshot":{"all":[{"id":"w1p1","status":"working"}]}}`, `{"asks":[]}`, `{"entries":[]}`)

	cfg := config{
		addr: url, token: token, nodeID: "laptop", stateDir: t.TempDir(),
		minBackoff: 10 * time.Millisecond, maxBackoff: 50 * time.Millisecond,
	}
	c := newConnector(cfg)
	c.dm = newDM(dmPath, "")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() { _ = c.run(ctx) }()

	// Several intervals pass. Without a pong the node would be stale by now.
	time.Sleep(500 * time.Millisecond)
	if hub.Stale("laptop") {
		t.Fatal("the node went stale: the connector did not answer a ping")
	}
	if !hub.Connected("laptop") {
		t.Fatal("the node is not connected")
	}
	units := hub.Units("laptop")
	if len(units) != 1 || units[0].Unknown {
		t.Fatalf("units = %+v, want one known unit", units)
	}
}

// TestConnectorAppliesFocusCommand: a command from bastion reaches the dm CLI.
func TestConnectorAppliesFocusCommand(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "focused")
	dmPath := filepath.Join(dir, "dm")
	script := "#!/bin/sh\nif [ \"$1\" = focus ]; then echo \"$2\" > " + marker + "; fi\nexit 0\n"
	if err := os.WriteFile(dmPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	c := &connector{cfg: config{stateDir: dir}, dm: newDM(dmPath, "")}
	cmd := acp.Command{ID: "c1", Action: acp.ActionFocus, Target: "w1p2"}
	if err := c.applyCommand(context.Background(), cmd); err != nil {
		t.Fatalf("applyCommand: %v", err)
	}
	raw, err := os.ReadFile(marker)
	if err != nil {
		t.Fatalf("the focus command never reached dm: %v", err)
	}
	if string(raw) != "w1p2\n" {
		t.Fatalf("focused %q, want w1p2", raw)
	}
}

// TestConnectorAppliesAnswerCommand: an answer is written to dm's stdin, which
// is how `dm ask answer` takes its body.
func TestConnectorAppliesAnswerCommand(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "answered")
	dmPath := filepath.Join(dir, "dm")
	script := "#!/bin/sh\nif [ \"$1\" = ask ]; then cat > " + marker + "; fi\nexit 0\n"
	if err := os.WriteFile(dmPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	c := &connector{cfg: config{stateDir: dir}, dm: newDM(dmPath, "")}
	args := json.RawMessage(`{"items":[{"questionIndex":0,"optionIndexes":[1]}],"note":"go"}`)
	cmd := acp.Command{ID: "c1", Action: acp.ActionAnswer, Target: "a1", Args: args}
	if err := c.applyCommand(context.Background(), cmd); err != nil {
		t.Fatalf("applyCommand: %v", err)
	}
	raw, err := os.ReadFile(marker)
	if err != nil {
		t.Fatalf("the answer never reached dm: %v", err)
	}
	var got answerArgs
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("the body dm received is not the answer: %v", err)
	}
	if len(got.Items) != 1 || got.Items[0].OptionIndexes[0] != 1 || got.Note != "go" {
		t.Fatalf("body = %+v", got)
	}
}

// TestConnectorRefusesSpawn: spawn is declared by the protocol and not
// implemented here, so it must refuse rather than silently succeed.
func TestConnectorRefusesSpawn(t *testing.T) {
	c := &connector{cfg: config{stateDir: t.TempDir()}, dm: newDM("dm", "")}
	if err := c.applyCommand(context.Background(), acp.Command{ID: "c1", Action: acp.ActionSpawn}); err == nil {
		t.Fatal("spawn was accepted")
	}
}

// TestConnectorRefusesUnknownAction: an action the connector does not know is
// refused, not ignored.
func TestConnectorRefusesUnknownAction(t *testing.T) {
	c := &connector{cfg: config{stateDir: t.TempDir()}, dm: newDM("dm", "")}
	if err := c.applyCommand(context.Background(), acp.Command{ID: "c1", Action: acp.Action("teleport")}); err == nil {
		t.Fatal("an unknown action was accepted")
	}
}

// TestEventAdvancesCursor: the cursor moves when the event is written, so a
// reconnect resumes from the event it already sent rather than repeating it.
func TestEventAdvancesCursor(t *testing.T) {
	hub, url := startBastion(t, server.Config{PingInterval: time.Hour, Now: time.Now})
	token, err := hub.Tokens().Mint("laptop")
	if err != nil {
		t.Fatal(err)
	}
	cfg := config{addr: url, token: token, nodeID: "laptop", stateDir: t.TempDir()}
	c := newConnector(cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ws, err := c.dial(ctx)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = ws.CloseNow() }()

	if err := c.sendEvent(ctx, ws, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusWorking}); err != nil {
		t.Fatalf("sendEvent: %v", err)
	}
	if c.cursor != 1 {
		t.Fatalf("cursor = %d, want 1", c.cursor)
	}

	// And it is on disk, so a restart resumes rather than replays.
	next := newConnector(cfg)
	if next.cursor != 1 {
		t.Fatalf("cursor after reload = %d, want 1", next.cursor)
	}
}

// TestSessionFlagFollowsSubcommand pins the argument order. dm parses a
// subcommand's own flags, so `dm -s main list --json` is rejected as an unknown
// flag while `dm list -s main --json` is accepted. Getting this wrong makes
// every read fail with a usage dump, which is how it was found.
func TestSessionFlagFollowsSubcommand(t *testing.T) {
	dir := t.TempDir()
	argvPath := filepath.Join(dir, "argv")
	dmPath := filepath.Join(dir, "dm")
	script := "#!/bin/sh\necho \"$@\" > " + argvPath + "\necho '{}'\n"
	if err := os.WriteFile(dmPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	d := newDM(dmPath, "main")
	if _, err := d.run(context.Background(), "list", "--json"); err != nil {
		t.Fatalf("run: %v", err)
	}
	raw, err := os.ReadFile(argvPath)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.TrimSpace(string(raw))
	if want := "list --json -s main"; got != want {
		t.Fatalf("argv = %q, want %q", got, want)
	}

	// And the streaming form agrees.
	cmd := d.subCommand(context.Background(), "notify/")
	got = strings.Join(cmd.Args[1:], " ")
	if want := "msg sub --prefix notify/ --json -s main"; got != want {
		t.Fatalf("sub argv = %q, want %q", got, want)
	}
}

// TestNoSessionFlagWhenUnset: an empty session must not produce a dangling
// flag, which dm would read as the next argument.
func TestNoSessionFlagWhenUnset(t *testing.T) {
	dir := t.TempDir()
	argvPath := filepath.Join(dir, "argv")
	dmPath := filepath.Join(dir, "dm")
	script := "#!/bin/sh\necho \"$@\" > " + argvPath + "\necho '{}'\n"
	if err := os.WriteFile(dmPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	d := newDM(dmPath, "")
	if _, err := d.run(context.Background(), "list", "--json"); err != nil {
		t.Fatalf("run: %v", err)
	}
	raw, err := os.ReadFile(argvPath)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(raw)); got != "list --json" {
		t.Fatalf("argv = %q, want no session flag", got)
	}
}

// TestCommandRoundTrip drives a command from the hub through the real
// connector to the real dm CLI and back.
//
// This is the whole command path in one test: SendCommand on the hub, the
// command frame on the wire, the connector's read loop, the dm call, the result
// frame, and the hub's pending map resolving it. Nothing is faked except dm.
func TestCommandRoundTrip(t *testing.T) {
	hub, url := startBastion(t, server.Config{PingInterval: time.Hour, Now: time.Now})
	token, err := hub.Tokens().Mint("laptop")
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	marker := filepath.Join(dir, "focused")
	dmPath := filepath.Join(dir, "dm")
	script := `#!/bin/sh
case "$*" in
  "list --json"*) echo '{"snapshot":{"all":[{"id":"w1p1","status":"working"}]}}' ;;
  "ask list --json"*) echo '{"asks":[]}' ;;
  "msg list --json"*) echo '{"entries":[]}' ;;
  focus*) echo "$2" > ` + marker + ` ;;
esac
exit 0
`
	if err := os.WriteFile(dmPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := config{
		addr: url, token: token, nodeID: "laptop", session: "main", stateDir: dir,
		minBackoff: 10 * time.Millisecond, maxBackoff: 50 * time.Millisecond,
	}
	c := newConnector(cfg)
	c.dm = newDM(dmPath, "")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	go func() { _ = c.run(ctx) }()

	// Wait for the node to be connected and synced before commanding it.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if hub.Connected("laptop") && len(hub.Units("laptop")) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !hub.Connected("laptop") {
		t.Fatal("the connector never connected")
	}

	result, err := hub.SendCommand(ctx, "laptop", acp.Command{
		ID: "c1", Action: acp.ActionFocus, Target: "w1p2",
	})
	if err != nil {
		t.Fatalf("SendCommand: %v", err)
	}
	if result.OK == nil || !*result.OK {
		t.Fatalf("result = %+v, want ok", result)
	}
	if result.ID != "c1" {
		t.Fatalf("result id = %q, want c1", result.ID)
	}

	raw, err := os.ReadFile(marker)
	if err != nil {
		t.Fatalf("the command never reached dm: %v", err)
	}
	if strings.TrimSpace(string(raw)) != "w1p2" {
		t.Fatalf("focused %q, want w1p2", raw)
	}
}

// TestCommandRefusedWithoutCapability: the hub refuses a command the connector
// did not declare, before it reaches the wire, and the refusal carries the
// command's id so the caller can correlate it.
func TestCommandRefusedWithoutCapability(t *testing.T) {
	hub, url := startBastion(t, server.Config{PingInterval: time.Hour, Now: time.Now})
	token, err := hub.Tokens().Mint("laptop")
	if err != nil {
		t.Fatal(err)
	}
	dmPath := stubDM(t, `{"snapshot":{"all":[]}}`, `{"asks":[]}`, `{"entries":[]}`)
	cfg := config{
		addr: url, token: token, nodeID: "laptop", session: "main", stateDir: t.TempDir(),
		minBackoff: 10 * time.Millisecond, maxBackoff: 50 * time.Millisecond,
	}
	c := newConnector(cfg)
	c.dm = newDM(dmPath, "")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	go func() { _ = c.run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !hub.Connected("laptop") {
		time.Sleep(10 * time.Millisecond)
	}

	// The connector declares report, answer, message and focus, but not spawn.
	result, err := hub.SendCommand(ctx, "laptop", acp.Command{ID: "c2", Action: acp.ActionSpawn})
	if err == nil {
		t.Fatal("a command without the capability was accepted")
	}
	if result.ID != "c2" {
		t.Fatalf("refusal id = %q, want c2", result.ID)
	}
	if result.OK == nil || *result.OK {
		t.Fatalf("result = %+v, want a refusal", result)
	}
}

// TestReplayAdvancesCursor: a resume replays the events after hello.since. They
// are already applied on bastion's side, so the connector must move its cursor
// past them. Leaving it behind makes every reconnect replay the same events and
// never make progress.
func TestReplayAdvancesCursor(t *testing.T) {
	hub, url := startBastion(t, server.Config{PingInterval: time.Hour, Now: time.Now})
	token, err := hub.Tokens().Mint("laptop")
	if err != nil {
		t.Fatal(err)
	}
	dmPath := stubDM(t, `{"snapshot":{"all":[{"id":"w1p1","status":"working"}]}}`, `{"asks":[]}`, `{"entries":[]}`)
	dir := t.TempDir()
	cfg := config{addr: url, token: token, nodeID: "laptop", session: "main", stateDir: dir}

	// Establish a baseline and deliver two events, then drop the connection
	// without persisting the cursor — the crash the review described.
	first := newConnector(cfg)
	first.dm = newDM(dmPath, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ws, err := first.dial(ctx)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if err := first.handshake(ctx, ws); err != nil {
		t.Fatalf("handshake: %v", err)
	}
	for i := 0; i < 2; i++ {
		if err := first.sendEvent(ctx, ws, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusWorking}); err != nil {
			t.Fatalf("sendEvent: %v", err)
		}
	}
	_ = ws.CloseNow()

	// A connector that believes it is at cursor 1 asks to resume from 1, so
	// bastion replays event 2.
	second := newConnector(cfg)
	second.dm = newDM(dmPath, "")
	second.mu.Lock()
	second.cursor = 1
	second.mu.Unlock()

	ws2, err := second.dial(ctx)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = ws2.CloseNow() }()

	node := acp.Node{ID: "laptop", Kind: "dm", Capabilities: []acp.Capability{acp.CapReport}}
	since := uint64(1)
	if err := writeFrame(ctx, ws2, acp.NewHelloFrame(acp.Version, node, &since)); err != nil {
		t.Fatalf("hello: %v", err)
	}
	if f, err := readFrame(ctx, ws2); err != nil || f.Type != acp.FrameWelcome {
		t.Fatalf("welcome: %v %q", err, f.Type)
	}

	// Read the replayed event the way serve does, and confirm the cursor moves.
	f, err := readFrame(ctx, ws2)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if f.Type != acp.FrameEvent {
		t.Fatalf("frame = %q, want a replayed event", f.Type)
	}
	second.setCursor(f.SeqValue())
	if got := second.getCursor(); got != 2 {
		t.Fatalf("cursor = %d, want 2 after the replay", got)
	}
	// And it is on disk, so the next reconnect does not replay again.
	if next := newConnector(cfg); next.getCursor() != 2 {
		t.Fatalf("cursor after reload = %d, want 2", next.getCursor())
	}
}

// TestServeHandlesReplayFrames: serve must not treat a replayed event as an
// unexpected frame and disconnect.
//
// The cursor is 1 with two events on the hub, which is the case the review
// described: the connector delivered event 1 but crashed before persisting, so
// bastion replays event 2. A cursor of 0 is not this case — handshake omits
// `since` at 0, so bastion asks for a snapshot instead.
func TestServeHandlesReplayFrames(t *testing.T) {
	hub, url := startBastion(t, server.Config{PingInterval: time.Hour, Now: time.Now})
	token, err := hub.Tokens().Mint("laptop")
	if err != nil {
		t.Fatal(err)
	}
	dmPath := stubDM(t, `{"snapshot":{"all":[{"id":"w1p1","status":"working"}]}}`, `{"asks":[]}`, `{"entries":[]}`)
	cfg := config{
		addr: url, token: token, nodeID: "laptop", session: "main", stateDir: t.TempDir(),
		minBackoff: 10 * time.Millisecond, maxBackoff: 50 * time.Millisecond,
	}

	// Seed the hub with two events from a first connector.
	seed := newConnector(cfg)
	seed.dm = newDM(dmPath, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ws, err := seed.dial(ctx)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if err := seed.handshake(ctx, ws); err != nil {
		t.Fatalf("handshake: %v", err)
	}
	for i := 0; i < 2; i++ {
		if err := seed.sendEvent(ctx, ws, acp.EventUnit, acp.Unit{ID: "w1p1", Status: acp.StatusWorking}); err != nil {
			t.Fatalf("sendEvent: %v", err)
		}
	}
	_ = ws.CloseNow()

	// A second connector resumes from 1 and receives event 2 as a replay.
	second := newConnector(cfg)
	second.dm = newDM(dmPath, "")
	second.mu.Lock()
	second.cursor = 1
	second.mu.Unlock()

	go func() { _ = second.run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if second.getCursor() >= 2 && hub.Connected("laptop") {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("the replay was not absorbed: cursor = %d, connected = %v",
		second.getCursor(), hub.Connected("laptop"))
}

// TestReportPaneDistinguishesNotFound: a pane that is gone is reported gone; a
// pane that could not be read is not, because a transient CLI failure would
// otherwise delete a live pane from bastion.
func TestReportPaneDistinguishesNotFound(t *testing.T) {
	hub, url := startBastion(t, server.Config{PingInterval: time.Hour, Now: time.Now})
	token, err := hub.Tokens().Mint("laptop")
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	// The stub fails the pane read with a non-zero exit, which is a read
	// failure, not a missing pane.
	dmPath := filepath.Join(dir, "dm")
	script := "#!/bin/sh\necho 'boom' >&2\nexit 3\n"
	if err := os.WriteFile(dmPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := config{addr: url, token: token, nodeID: "laptop", session: "main", stateDir: dir}
	c := newConnector(cfg)
	c.dm = newDM(dmPath, "")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ws, err := c.dial(ctx)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = ws.CloseNow() }()

	// A read failure must not produce a gone event.
	if err := c.reportPane(ctx, ws, "w1p1"); err != nil {
		t.Fatalf("reportPane: %v", err)
	}
	if got := c.getCursor(); got != 0 {
		t.Fatalf("cursor = %d, want 0: a read failure reported a pane gone", got)
	}

	// A pane that is genuinely absent is reported gone.
	okPath := stubDM(t, `{"snapshot":{"all":[{"id":"w1p1","status":"working"}]}}`, `{"asks":[]}`, `{"entries":[]}`)
	c.dm = newDM(okPath, "")
	if err := c.reportPane(ctx, ws, "w9p9"); err != nil {
		t.Fatalf("reportPane: %v", err)
	}
	if got := c.getCursor(); got != 1 {
		t.Fatalf("cursor = %d, want 1: a missing pane was not reported gone", got)
	}
}

// TestReconcileReportsNewAsksAndMessages: the notify lane carries pane changes
// only, so asks and messages are reconciled on the same tick. Without it a new
// ask stays invisible and an answered one stays open for the life of the
// connection.
func TestReconcileReportsNewAsksAndMessages(t *testing.T) {
	hub, url := startBastion(t, server.Config{PingInterval: time.Hour, Now: time.Now})
	token, err := hub.Tokens().Mint("laptop")
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	askPath := filepath.Join(dir, "asks.json")
	msgPath := filepath.Join(dir, "msgs.json")
	if err := os.WriteFile(askPath, []byte(`{"asks":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(msgPath, []byte(`{"entries":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	dmPath := filepath.Join(dir, "dm")
	script := `#!/bin/sh
case "$*" in
  "list --json"*) echo '{"snapshot":{"all":[{"id":"w1p1","status":"working"}]}}' ;;
  "ask list --json"*) cat ` + askPath + ` ;;
  "msg list --json"*) cat ` + msgPath + ` ;;
  *) echo '{}' ;;
esac
`
	if err := os.WriteFile(dmPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := config{addr: url, token: token, nodeID: "laptop", session: "main", stateDir: dir}
	c := newConnector(cfg)
	c.dm = newDM(dmPath, "")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ws, err := c.dial(ctx)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = ws.CloseNow() }()

	// Nothing new: no frames.
	if err := c.reconcile(ctx, ws); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := c.getCursor(); got != 0 {
		t.Fatalf("cursor = %d, want 0 for a steady state", got)
	}

	// A new ask and a new message appear.
	if err := os.WriteFile(askPath, []byte(`{"asks":[{"id":"a1","pane":"w1p1","toolCallId":"t1","questions":[{"header":"Base","question":"Which?","options":[]}]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(msgPath, []byte(`{"entries":[{"seq":1,"key":"lane/x","state":"blocked","msg":"needs a token","at":"2026-12-14T10:00:00Z"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := c.reconcile(ctx, ws); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := c.getCursor(); got != 2 {
		t.Fatalf("cursor = %d, want 2 for one ask and one message", got)
	}

	// A second pass over the same state sends nothing.
	if err := c.reconcile(ctx, ws); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := c.getCursor(); got != 2 {
		t.Fatalf("cursor = %d, want 2: a steady state re-sent", got)
	}

	// The ask is answered, so it leaves the list and is reported gone.
	if err := os.WriteFile(askPath, []byte(`{"asks":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := c.reconcile(ctx, ws); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := c.getCursor(); got != 3 {
		t.Fatalf("cursor = %d, want 3 for the gone ask", got)
	}
}

// TestDialRefusesBadURL: a malformed address is an error, not a panic.
func TestDialRefusesBadURL(t *testing.T) {
	c := &connector{cfg: config{addr: "not a url", token: "t"}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := c.dial(ctx); err == nil {
		t.Fatal("a malformed address was accepted")
	}
}
