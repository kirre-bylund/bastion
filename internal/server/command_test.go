package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/kirre-bylund/bastion/internal/acp"
)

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
