package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/kirre-bylund/bastion/internal/acp"
)

// dm is the connector's whole view of the session. Every method is one
// `dm ... --json` call, which is the plugin contract: the CLI is the API, and
// there is no dm library to link against.
//
// The binary is resolved once, so a test can point it at a stub.
type dm struct {
	bin     string
	session string
}

// newDM resolves the dm binary and the session it reports on.
func newDM(bin, session string) *dm {
	if bin == "" {
		bin = "dm"
	}
	return &dm{bin: bin, session: session}
}

// listReply is the shape `dm list --json` prints. Only the fields the connector
// maps are decoded; the rest of the snapshot is the TUI's business.
type listReply struct {
	Snapshot struct {
		Session string `json:"session"`
		All     []struct {
			ID            string `json:"id"`
			Status        string `json:"status"`
			Agent         bool   `json:"agent"`
			Cwd           string `json:"cwd"`
			Branch        string `json:"branch"`
			Dirty         bool   `json:"dirty"`
			Added         int    `json:"added"`
			Deleted       int    `json:"deleted"`
			WorkspaceName string `json:"workspaceName"`
			WindowName    string `json:"windowName"`
			Focus         bool   `json:"focus"`
		} `json:"all"`
	} `json:"snapshot"`
}

// units reads the session's panes and maps each to an ACP unit.
//
// A pane is the unit because that is what dm has: one process, one PTY, one
// status. The mapping is the adapter table in 0004 §The dm adapter.
func (d *dm) units(ctx context.Context) ([]acp.Unit, error) {
	out, err := d.run(ctx, "list", "--json")
	if err != nil {
		return nil, err
	}
	var reply listReply
	if err := json.Unmarshal(out, &reply); err != nil {
		return nil, fmt.Errorf("dm list --json: %w", err)
	}
	units := make([]acp.Unit, 0, len(reply.Snapshot.All))
	for _, p := range reply.Snapshot.All {
		units = append(units, acp.Unit{
			ID:     p.ID,
			Label:  paneLabel(p.WindowName, p.Cwd),
			Status: mapStatus(p.Status),
			Detail: p.Status,
			Meta:   paneMeta(p.Cwd, p.Branch, p.Dirty, p.Added, p.Deleted, p.WorkspaceName, p.WindowName, p.Agent, p.Focus),
		})
	}
	return units, nil
}

// paneLabel is the one line a human reads in a list. The window name is the
// folder dm opened it in, so it is the most useful short label a pane has.
func paneLabel(windowName, cwd string) string {
	if windowName != "" {
		return windowName
	}
	if cwd != "" {
		return cwd
	}
	return ""
}

// paneMeta is the free-form bag 0004 says bastion never interprets. It carries
// what a UI will want to show without the connector having to guess which
// fields matter: the folder, the branch, and whether the tree is dirty.
func paneMeta(cwd, branch string, dirty bool, added, deleted int, workspace, window string, agent, focus bool) map[string]any {
	meta := map[string]any{}
	if cwd != "" {
		meta["cwd"] = cwd
	}
	if branch != "" {
		meta["branch"] = branch
	}
	if dirty {
		meta["dirty"] = true
		meta["added"] = added
		meta["deleted"] = deleted
	}
	if workspace != "" {
		meta["workspace"] = workspace
	}
	if window != "" {
		meta["window"] = window
	}
	if agent {
		meta["agent"] = true
	}
	if focus {
		meta["focus"] = true
	}
	return meta
}

// mapStatus turns dm's OSC 7501 state into one of the five ACP statuses.
//
// dm reports the agent's own word, which is not the protocol's vocabulary. The
// mapping is deliberately total: an unknown word becomes idle rather than
// inventing a sixth status, because 0004 fixes the set at five.
func mapStatus(s string) acp.Status {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "working":
		return acp.StatusWorking
	case "blocked":
		return acp.StatusBlocked
	case "done":
		return acp.StatusDone
	case "error":
		return acp.StatusError
	default:
		return acp.StatusIdle
	}
}

// askReply is the shape `dm ask list --json` prints.
type askReply struct {
	Asks []struct {
		ID     string `json:"id"`
		Pane   string `json:"pane"`
		State  string `json:"state"`
		Tool   string `json:"toolCall"`
		Header string `json:"header"`
	} `json:"asks"`
}

// asks reads the open question sets and maps each to an ACP ask.
//
// Only open asks are reported: an answered one is the agent's business, and
// bastion's job is to show what still needs a human.
func (d *dm) asks(ctx context.Context) ([]acp.Ask, error) {
	out, err := d.run(ctx, "ask", "list", "--json")
	if err != nil {
		return nil, err
	}
	var reply askReply
	if err := json.Unmarshal(out, &reply); err != nil {
		return nil, fmt.Errorf("dm ask list --json: %w", err)
	}
	asks := make([]acp.Ask, 0, len(reply.Asks))
	for _, a := range reply.Asks {
		if a.State != "open" {
			continue
		}
		asks = append(asks, acp.Ask{
			ID:    a.ID,
			Unit:  a.Pane,
			Title: askTitle(a.Header, a.Tool),
			Questions: []acp.Question{{
				Header:   a.Header,
				Question: askTitle(a.Header, a.Tool),
			}},
		})
	}
	return asks, nil
}

// askTitle is the one line an ask shows in a list. dm's list carries the header
// and the tool call, not the question text, so the title is built from those.
func askTitle(header, tool string) string {
	switch {
	case header != "" && tool != "":
		return header + " (" + tool + ")"
	case header != "":
		return header
	case tool != "":
		return tool
	default:
		return "question"
	}
}

// msgReply is the shape `dm msg list --json` prints.
type msgReply struct {
	Entries []struct {
		Seq   uint64 `json:"seq"`
		Key   string `json:"key"`
		State string `json:"state"`
		Msg   string `json:"msg"`
		At    string `json:"at"`
	} `json:"entries"`
}

// messages reads the box and maps each entry to an ACP message.
func (d *dm) messages(ctx context.Context) ([]acp.Message, error) {
	out, err := d.run(ctx, "msg", "list", "--json")
	if err != nil {
		return nil, err
	}
	var reply msgReply
	if err := json.Unmarshal(out, &reply); err != nil {
		return nil, fmt.Errorf("dm msg list --json: %w", err)
	}
	msgs := make([]acp.Message, 0, len(reply.Entries))
	for _, e := range reply.Entries {
		msgs = append(msgs, acp.Message{
			Seq:   e.Seq,
			Key:   e.Key,
			State: e.State,
			Body:  e.Msg,
			At:    parseTime(e.At),
		})
	}
	return msgs, nil
}

// parseTime reads dm's RFC 3339 timestamp. An unparseable one is the zero time
// rather than an error: a message with a wrong clock is still a message, and
// dropping it would lose the entry.
func parseTime(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}
	}
	return t
}

// unit reads one pane and maps it to an ACP unit.
func (d *dm) unit(ctx context.Context, id string) (acp.Unit, error) {
	units, err := d.units(ctx)
	if err != nil {
		return acp.Unit{}, err
	}
	for _, u := range units {
		if u.ID == id {
			return u, nil
		}
	}
	return acp.Unit{}, fmt.Errorf("no pane %q", id)
}

// subCommand builds the `dm msg sub` process for a key prefix. It is a process
// rather than a call because the subscription streams until it is killed.
func (d *dm) subCommand(ctx context.Context, prefix string) *exec.Cmd {
	args := []string{"msg", "sub", "--prefix", prefix, "--json"}
	if d.session != "" {
		args = append(args, "-s", d.session)
	}
	return exec.CommandContext(ctx, d.bin, args...)
}

// run executes one dm command and returns its stdout.
//
// The session is passed as a flag rather than inherited from the environment so
// the connector reports the session it was told to, not whichever one happens
// to be ambient.
func (d *dm) run(ctx context.Context, args ...string) ([]byte, error) {
	return d.runStdin(ctx, nil, args...)
}

// runStdin is run with a body on stdin, for the verbs that read one: an ask
// answer is too big for argv, so dm takes it on stdin.
//
// The session flag goes after the subcommand, not before it. dm parses a
// subcommand's own flags, so `dm -s main list --json` is rejected as an unknown
// flag while `dm list -s main --json` is accepted.
func (d *dm) runStdin(ctx context.Context, stdin []byte, args ...string) ([]byte, error) {
	full := args
	if d.session != "" {
		full = append(append([]string{}, args...), "-s", d.session)
	}
	cmd := exec.CommandContext(ctx, d.bin, full...)
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	out, err := cmd.Output()
	if err != nil {
		var stderr string
		if ee, ok := err.(*exec.ExitError); ok {
			stderr = strings.TrimSpace(string(ee.Stderr))
		}
		if stderr != "" {
			return nil, fmt.Errorf("dm %s: %w: %s", strings.Join(args, " "), err, stderr)
		}
		return nil, fmt.Errorf("dm %s: %w", strings.Join(args, " "), err)
	}
	return out, nil
}
