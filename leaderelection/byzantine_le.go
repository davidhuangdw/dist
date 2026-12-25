package leaderelection

import (
	"dist/link"
	"dist/node"
	"dist/utils"
)

type bleComplain struct {
	Target node.ID
}

// ByzantineLE implements passive Byzantine leader election over AuthLink
// by permanently excluding nodes with f+1 distinct complaints and trusting
// the highest-ranked remaining peer.
//
// Model: Byzantine (n >= 3f+1, at most f faulty nodes).
// Uses: AuthLink (shared via node.Reactor).
//
// Properties:
//   - Agreement: all correct nodes converge to the same highest-ranked non-faulty leader.
//   - Slander resistance: up to f Byzantine peers cannot depose a correct leader.
//   - Completeness: any target with f+1 distinct complaints is replaced.
//
// Notes (vs. RotatingByzantineLE):
//   - Permanent exclusion: once a peer hits f+1 complaints it is blacklisted forever.
//   - Single threshold (f+1), passive: fast failover, but a falsely accused correct peer cannot return.
type ByzantineLE struct {
	*node.Reactor

	al         *link.AuthLink
	f          int
	leader     node.ID
	faulty     map[node.ID]bool
	complaints map[node.ID]map[node.ID]bool // target -> set of complainers
}

// NewByzantineLE attaches a ByzantineLE to r.
func NewByzantineLE(r *node.Reactor, auth *link.Authority) *ByzantineLE {
	peers := r.Peers()
	le := &ByzantineLE{
		Reactor:    r,
		al:         link.UseAuth(r, auth),
		f:          (len(peers) - 1) / 3,
		faulty:     make(map[node.ID]bool),
		complaints: make(map[node.ID]map[node.ID]bool),
		leader:     monoLeader(peers),
	}
	r.On(le.onALDeliver)
	if le.leader != "" {
		r.Emit(Trust{ID: le.leader})
	}
	return le
}

// UseByzantineLE returns the shared ByzantineLE on r.
func UseByzantineLE(r *node.Reactor, auth *link.Authority) *ByzantineLE {
	return r.Use("le.byzantine", func() *ByzantineLE {
		return NewByzantineLE(r, auth)
	})
}

// Leader returns the currently trusted leader ID.
func (b *ByzantineLE) Leader() node.ID {
	return b.leader
}

// Complain broadcasts an authenticated complaint about target.
// Target is excluded once f+1 distinct peers complain.
func (b *ByzantineLE) Complain(target node.ID) {
	if b.faulty[target] {
		return
	}
	b.recordComplaint(target, b.ID())
	msg := bleComplain{Target: target}
	for _, p := range b.Peers() {
		if p != b.ID() {
			b.al.Send(p, msg)
		}
	}
}

func (b *ByzantineLE) onALDeliver(ev link.ALDeliver) {
	msg, ok := ev.Payload.(bleComplain)
	if !ok {
		return
	}
	b.recordComplaint(msg.Target, ev.From)
}

func (b *ByzantineLE) recordComplaint(target, from node.ID) {
	if b.faulty[target] {
		return
	}
	if b.complaints[target] == nil {
		b.complaints[target] = make(map[node.ID]bool)
	}
	b.complaints[target][from] = true
	if len(b.complaints[target]) >= b.f+1 {
		b.faulty[target] = true
		b.updateLeader()
	}
}

func (b *ByzantineLE) updateLeader() {
	next := monoLeader(utils.Exclude(b.Peers(), b.faulty))
	if next == "" || next == b.leader {
		return
	}
	b.leader = next
	b.Emit(Trust{ID: next})
}
