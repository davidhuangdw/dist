package node

// ID uniquely identifies a node in a simulated cluster.
type ID string

// Message is the common envelope passed between simulated nodes.
type Message struct {
	From    ID
	To      ID
	Type    string
	Payload any
}

// Node represents a deterministic state-machine node.
// Implementations should avoid spawning goroutines or reading wall-clock time;
// all external input arrives via Step and Tick.
type Node interface {
	ID() ID
	Step(msg Message) []Message
	Tick() []Message
}

// Recoverable is an optional interface for nodes in the crash-recovery model.
// Cluster.Recover invokes OnRecovery when bringing a crashed node back online.
type Recoverable interface {
	OnRecovery() []Message
}
