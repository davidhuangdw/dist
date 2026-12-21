package node

// ID identifies a node.
type ID string

// Message is the wire envelope between nodes.
type Message struct {
	From    ID
	To      ID
	Type    string
	Payload any
}

// Node is a deterministic state machine driven by Step and Tick.
type Node interface {
	ID() ID
	Step(msg Message) []Message
	Tick() []Message
}

// Recoverable is an optional hook invoked by Cluster.Recover.
type Recoverable interface {
	OnRecovery() []Message
}
