// Package acp implements the Agent Control Protocol: the wire between a
// connector and bastion.
//
// It is pure types and JSON. There is no transport here; the control plane that
// speaks it lives in internal/server. The protocol is specified in
// docs/decisions/0004-connector-protocol.md.
package acp

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Version is the protocol string a connector sends in hello.
const Version = "acp/1"

// Major is the protocol major version this package speaks.
const Major = 1

// ParseVersion returns the major version of an "acp/<major>" protocol string.
func ParseVersion(s string) (int, error) {
	name, num, ok := strings.Cut(s, "/")
	if !ok || name != "acp" {
		return 0, fmt.Errorf("acp: malformed protocol %q, want acp/<major>", s)
	}
	major, err := strconv.Atoi(num)
	if err != nil || major < 0 {
		return 0, fmt.Errorf("acp: malformed protocol %q, want acp/<major>", s)
	}
	return major, nil
}

// Status is a unit's state. There are five, and nothing else is a status.
type Status string

const (
	// StatusIdle is a unit with nothing to do.
	StatusIdle Status = "idle"
	// StatusWorking is a unit that is alive and on it.
	StatusWorking Status = "working"
	// StatusBlocked is a unit that cannot proceed without a decision.
	StatusBlocked Status = "blocked"
	// StatusDone is a unit whose work is in place and whose accept passed.
	StatusDone Status = "done"
	// StatusError is a unit that stopped on a failure.
	StatusError Status = "error"
)

// Valid reports whether s is one of the five statuses.
func (s Status) Valid() bool {
	switch s {
	case StatusIdle, StatusWorking, StatusBlocked, StatusDone, StatusError:
		return true
	}
	return false
}

// Capability is something a connector declares it can do. A command whose
// capability was not declared is refused.
type Capability string

const (
	// CapReport lets a connector send snapshots and events.
	CapReport Capability = "report"
	// CapAnswer lets bastion answer an ask on the connector's side.
	CapAnswer Capability = "answer"
	// CapMessage lets bastion post to the connector's message box.
	CapMessage Capability = "message"
	// CapSpawn lets bastion ask the connector to start a unit.
	CapSpawn Capability = "spawn"
	// CapFocus lets bastion move the connector's focus to a unit.
	CapFocus Capability = "focus"
)

// Valid reports whether c is one of the five capabilities.
func (c Capability) Valid() bool {
	switch c {
	case CapReport, CapAnswer, CapMessage, CapSpawn, CapFocus:
		return true
	}
	return false
}

// Action is a command's verb.
type Action string

const (
	// ActionAnswer answers an ask on the connector's side.
	ActionAnswer Action = "answer"
	// ActionMessage posts to the connector's message box.
	ActionMessage Action = "message"
	// ActionSpawn asks the connector to start a unit.
	ActionSpawn Action = "spawn"
	// ActionFocus moves the connector's focus to a unit.
	ActionFocus Action = "focus"
)

// Capability returns the capability a connector must declare to receive the
// action.
func (a Action) Capability() (Capability, error) {
	switch a {
	case ActionAnswer:
		return CapAnswer, nil
	case ActionMessage:
		return CapMessage, nil
	case ActionSpawn:
		return CapSpawn, nil
	case ActionFocus:
		return CapFocus, nil
	}
	return "", fmt.Errorf("acp: unknown action %q", a)
}

// Node is the connector itself. Kind is free text and bastion never branches on
// it; it is for the human and for routing rules.
type Node struct {
	ID           string         `json:"id"`
	Kind         string         `json:"kind"`
	Label        string         `json:"label,omitempty"`
	Host         string         `json:"host,omitempty"`
	Capabilities []Capability   `json:"capabilities"`
	Meta         map[string]any `json:"meta,omitempty"`
}

// HasCapability reports whether the node declared c.
func (n Node) HasCapability(c Capability) bool {
	for _, have := range n.Capabilities {
		if have == c {
			return true
		}
	}
	return false
}

// Unit is anything that can need attention.
type Unit struct {
	ID     string         `json:"id"`
	Label  string         `json:"label,omitempty"`
	Status Status         `json:"status"`
	Detail string         `json:"detail,omitempty"`
	Meta   map[string]any `json:"meta,omitempty"`
}

// Ask is a request for a human decision.
type Ask struct {
	ID        string     `json:"id"`
	Unit      string     `json:"unit,omitempty"`
	Title     string     `json:"title"`
	Created   time.Time  `json:"created"`
	Questions []Question `json:"questions"`
}

// Question is one decision inside an ask. A question with no options is
// freeform.
type Question struct {
	Header   string   `json:"header,omitempty"`
	Question string   `json:"question"`
	Multi    bool     `json:"multi,omitempty"`
	Options  []Option `json:"options,omitempty"`
}

// Option is one choice in a question.
type Option struct {
	Label       string `json:"label"`
	Description string `json:"description,omitempty"`
}

// Message is a log entry. Seq is per node and only grows; it is the resume
// cursor.
type Message struct {
	Seq   uint64    `json:"seq"`
	Key   string    `json:"key"`
	State string    `json:"state,omitempty"`
	Body  string    `json:"body"`
	At    time.Time `json:"at"`
}

// UnmarshalJSON requires an explicit seq.
//
// A message without one, or with a null one, would decode as Seq 0. Two such
// events at different envelope sequences would both be acknowledged and advance
// the cursor, while appendMessage replaced the first with the second because
// both have identity 0; a corrected retry would then look already applied. An
// explicit zero is still a valid seq, so presence is what is checked, not the
// value.
func (m *Message) UnmarshalJSON(b []byte) error {
	type plain Message
	var aux struct {
		plain
		Seq *uint64 `json:"seq"`
	}
	if err := json.Unmarshal(b, &aux); err != nil {
		return err
	}
	if aux.Seq == nil {
		return fmt.Errorf("acp: message without seq")
	}
	*m = Message(aux.plain)
	m.Seq = *aux.Seq
	return nil
}

// Gone is the object of a gone event: the id of what disappeared.
type Gone struct {
	ID string `json:"id"`
}

// FrameType names a frame.
type FrameType string

const (
	// FrameHello opens a connection: protocol, node identity, and the cursor
	// the connector last delivered.
	FrameHello FrameType = "hello"
	// FrameSnapshot is a connector's full state, sent after welcome asks for it.
	FrameSnapshot FrameType = "snapshot"
	// FrameEvent is one change to a connector's state.
	FrameEvent FrameType = "event"
	// FrameResult is a connector's answer to a command.
	FrameResult FrameType = "result"
	// FramePong answers a ping.
	FramePong FrameType = "pong"

	// FrameWelcome is bastion's answer to hello: identity, limits, and whether
	// a snapshot is wanted.
	FrameWelcome FrameType = "welcome"
	// FrameCommand is one instruction from bastion.
	FrameCommand FrameType = "command"
	// FramePing asks the connector to prove it is alive.
	FramePing FrameType = "ping"
	// FrameAck confirms an event was ingested.
	FrameAck FrameType = "ack"
)

// EventKind names what an event carries.
type EventKind string

const (
	// EventUnit carries a unit's new state.
	EventUnit EventKind = "unit"
	// EventAsk carries an ask that was opened or answered.
	EventAsk EventKind = "ask"
	// EventMessage carries one message log entry.
	EventMessage EventKind = "message"
	// EventGone carries the id of an object that left the connector.
	EventGone EventKind = "gone"
)

// Limits is what bastion tells a connector about the connection.
type Limits struct {
	MaxFrameBytes  int64 `json:"max_frame_bytes"`
	PingIntervalMS int   `json:"ping_interval_ms"`
	ReplayWindow   int   `json:"replay_window"`
}

// Command is a bastion to connector instruction.
type Command struct {
	ID     string          `json:"id"`
	Action Action          `json:"action"`
	Target string          `json:"target,omitempty"`
	Args   json.RawMessage `json:"args,omitempty"`
}

// Frame is one JSON object on the wire. Every frame type shares the envelope; a
// field is present only for the frames that use it.
type Frame struct {
	Type FrameType `json:"type"`

	// hello
	Protocol string  `json:"protocol,omitempty"`
	Node     *Node   `json:"node,omitempty"`
	Since    *uint64 `json:"since,omitempty"`

	// snapshot
	Units    []Unit    `json:"units,omitempty"`
	Asks     []Ask     `json:"asks,omitempty"`
	Messages []Message `json:"messages,omitempty"`

	// snapshot, event, ack
	Seq *uint64 `json:"seq,omitempty"`

	// event
	Kind   EventKind       `json:"kind,omitempty"`
	Object json.RawMessage `json:"object,omitempty"`

	// result, command
	ID     string          `json:"id,omitempty"`
	OK     *bool           `json:"ok,omitempty"`
	Error  string          `json:"error,omitempty"`
	Action Action          `json:"action,omitempty"`
	Target string          `json:"target,omitempty"`
	Args   json.RawMessage `json:"args,omitempty"`

	// ping, pong
	Nonce string `json:"nonce,omitempty"`

	// welcome
	NodeID     string    `json:"node_id,omitempty"`
	ServerTime time.Time `json:"server_time,omitempty"`
	Limits     *Limits   `json:"limits,omitempty"`
	// Snapshot asks the connector for a full snapshot. It is false when bastion
	// can resume from hello.since instead.
	Snapshot *bool `json:"snapshot,omitempty"`
}

// SeqValue returns the frame's seq, or zero when it carries none.
func (f Frame) SeqValue() uint64 {
	if f.Seq == nil {
		return 0
	}
	return *f.Seq
}

// DecodeObject returns the event's object as the concrete type its kind names.
func (f Frame) DecodeObject() (any, error) {
	switch f.Kind {
	case EventUnit:
		var v Unit
		if err := json.Unmarshal(f.Object, &v); err != nil {
			return nil, fmt.Errorf("acp: event object is not a unit: %w", err)
		}
		return v, nil
	case EventAsk:
		var v Ask
		if err := json.Unmarshal(f.Object, &v); err != nil {
			return nil, fmt.Errorf("acp: event object is not an ask: %w", err)
		}
		return v, nil
	case EventMessage:
		var v Message
		if err := json.Unmarshal(f.Object, &v); err != nil {
			return nil, fmt.Errorf("acp: event object is not a message: %w", err)
		}
		return v, nil
	case EventGone:
		var v Gone
		if err := json.Unmarshal(f.Object, &v); err != nil {
			return nil, fmt.Errorf("acp: event object is not a gone: %w", err)
		}
		return v, nil
	}
	return nil, fmt.Errorf("acp: unknown event kind %q", f.Kind)
}

// Validate reports whether the frame carries what its type requires.
func (f Frame) Validate() error {
	switch f.Type {
	case FrameHello:
		if f.Protocol == "" {
			return fmt.Errorf("acp: hello without protocol")
		}
		if f.Node == nil || f.Node.ID == "" {
			return fmt.Errorf("acp: hello without node id")
		}
	case FrameSnapshot:
		if f.Seq == nil {
			return fmt.Errorf("acp: snapshot without seq")
		}
		for _, u := range f.Units {
			if err := validateUnit(u); err != nil {
				return err
			}
		}
		for _, a := range f.Asks {
			if a.ID == "" {
				return fmt.Errorf("acp: snapshot ask without id")
			}
		}
	case FrameEvent:
		if f.Seq == nil {
			return fmt.Errorf("acp: event without seq")
		}
		obj, err := f.DecodeObject()
		if err != nil {
			return err
		}
		switch v := obj.(type) {
		case Unit:
			if err := validateUnit(v); err != nil {
				return err
			}
		case Ask:
			if v.ID == "" {
				return fmt.Errorf("acp: ask event without id")
			}
		case Gone:
			if v.ID == "" {
				return fmt.Errorf("acp: gone event without id")
			}
		}
	case FrameResult:
		if f.OK == nil {
			return fmt.Errorf("acp: result without ok")
		}
		if f.ID == "" {
			// A handshake refusal happens before any command exists, so it has
			// no id to correlate. Only a failure may omit it; a successful
			// result without an id cannot be correlated to anything.
			if *f.OK || f.Error == "" {
				return fmt.Errorf("acp: result without id must be a failure with an error")
			}
		}
	case FramePong:
		if f.Nonce == "" {
			return fmt.Errorf("acp: pong without nonce")
		}
	case FrameWelcome:
		if f.NodeID == "" {
			return fmt.Errorf("acp: welcome without node_id")
		}
	case FrameCommand:
		if f.ID == "" {
			return fmt.Errorf("acp: command without id")
		}
		if _, err := f.Action.Capability(); err != nil {
			return err
		}
	case FramePing:
		if f.Nonce == "" {
			return fmt.Errorf("acp: ping without nonce")
		}
	case FrameAck:
		if f.Seq == nil {
			return fmt.Errorf("acp: ack without seq")
		}
	default:
		return fmt.Errorf("acp: unknown frame type %q", f.Type)
	}
	return nil
}

// validateUnit reports whether u is publishable. An id is the key bastion
// stores the unit under, so a missing one would overwrite the empty-string
// entry and make a corrected retry at the same seq look already applied. A
// unit's status is protocol data, so an unknown or missing one is malformed
// rather than something bastion renders as known.
func validateUnit(u Unit) error {
	if u.ID == "" {
		return fmt.Errorf("acp: unit without id")
	}
	if !u.Status.Valid() {
		return fmt.Errorf("acp: unit %q has status %q, want one of the five", u.ID, u.Status)
	}
	return nil
}

// NewHelloFrame builds a hello frame.
func NewHelloFrame(protocol string, node Node, since *uint64) Frame {
	return Frame{Type: FrameHello, Protocol: protocol, Node: &node, Since: since}
}

// NewWelcomeFrame builds a welcome frame. snapshot asks the connector for a full
// snapshot; it is false when bastion resumed from hello.since.
func NewWelcomeFrame(nodeID string, at time.Time, limits Limits, snapshot bool) Frame {
	return Frame{
		Type:       FrameWelcome,
		NodeID:     nodeID,
		ServerTime: at,
		Limits:     &limits,
		Snapshot:   &snapshot,
	}
}

// NewSnapshotFrame builds a snapshot frame.
func NewSnapshotFrame(units []Unit, asks []Ask, messages []Message, seq uint64) Frame {
	return Frame{Type: FrameSnapshot, Units: units, Asks: asks, Messages: messages, Seq: &seq}
}

// NewEventFrame builds an event frame carrying obj.
func NewEventFrame(seq uint64, kind EventKind, obj any) (Frame, error) {
	raw, err := json.Marshal(obj)
	if err != nil {
		return Frame{}, fmt.Errorf("acp: marshal event object: %w", err)
	}
	return Frame{Type: FrameEvent, Seq: &seq, Kind: kind, Object: raw}, nil
}

// NewResultFrame builds a result frame.
func NewResultFrame(id string, ok bool, errText string) Frame {
	return Frame{Type: FrameResult, ID: id, OK: &ok, Error: errText}
}

// NewCommandFrame builds a command frame.
func NewCommandFrame(c Command) Frame {
	return Frame{Type: FrameCommand, ID: c.ID, Action: c.Action, Target: c.Target, Args: c.Args}
}

// NewPingFrame builds a ping frame.
func NewPingFrame(nonce string) Frame {
	return Frame{Type: FramePing, Nonce: nonce}
}

// NewPongFrame builds a pong frame.
func NewPongFrame(nonce string) Frame {
	return Frame{Type: FramePong, Nonce: nonce}
}

// NewAckFrame builds an ack frame.
func NewAckFrame(seq uint64) Frame {
	return Frame{Type: FrameAck, Seq: &seq}
}
