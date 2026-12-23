package leaderelection

import (
	"slices"

	fd "dist/failuredetector"
	"dist/node"
)

// Trust is emitted when the elected leader changes.
type Trust struct {
	ID node.ID
}

// MonarchicalLE implements eventual leader election (◇Ω) by trusting
// the highest-ranked non-suspected peer.
//
// Model: crash-stop (partially synchronous system).
// Uses: EventualPerfectFD (shared via node.Reactor).
//
// Properties:
//   - Eventual accuracy: eventually every correct node trusts some correct node.
//   - Eventual agreement: eventually all correct nodes trust the same leader.
type MonarchicalLE struct {
	*node.Reactor

	fd     *fd.EventualPerfectFD
	leader node.ID
}

// NewMonarchicalLE attaches a MonarchicalLE to r.
func NewMonarchicalLE(r *node.Reactor, timeout int) *MonarchicalLE {
	det := fd.UseEventualPerfectFD(r, timeout)
	le := &MonarchicalLE{
		Reactor: r,
		fd:      det,
		leader:  monoLeader(det.Alive()),
	}
	r.On(le.onSuspect)
	r.On(le.onRestore)
	if le.leader != "" {
		r.Emit(Trust{ID: le.leader})
	}
	return le
}

// UseMonarchicalLE returns the shared MonarchicalLE on r.
func UseMonarchicalLE(r *node.Reactor, timeout int) *MonarchicalLE {
	return r.Use("le.monarchical", func() *MonarchicalLE {
		return NewMonarchicalLE(r, timeout)
	})
}

// Leader returns the currently trusted leader ID.
func (m *MonarchicalLE) Leader() node.ID {
	return m.leader
}

func (m *MonarchicalLE) onSuspect(fd.Suspect) {
	m.updateLeader()
}

func (m *MonarchicalLE) onRestore(fd.Restore) {
	m.updateLeader()
}

func (m *MonarchicalLE) updateLeader() {
	next := monoLeader(m.fd.Alive())
	if next == "" || next == m.leader {
		return
	}
	m.leader = next
	m.Emit(Trust{ID: next})
}

func monoLeader(alive []node.ID) node.ID {
	if len(alive) == 0 {
		return ""
	}
	return slices.Max(alive)
}
