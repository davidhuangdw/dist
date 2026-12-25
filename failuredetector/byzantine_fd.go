package failuredetector

import (
	"dist/link"
	"dist/node"
)

type byzSuspect struct {
	Target node.ID
}

// ByzantineFD implements a passive Byzantine failure detector over AuthLink.
//
// Model: Byzantine (n >= 3f+1, at most f faulty nodes).
// Uses: AuthLink (shared via node.Reactor).
//
// No heartbeats are sent: a Byzantine node can answer heartbeats while ignoring
// or equivocating on protocol requests. Upper layers call Complain(target) when
// real requests time out or violate protocol rules.
//
// Properties:
//   - Completeness: any peer accused by f+1 distinct peers is permanently suspected.
//   - Slander resistance: up to f Byzantine peers cannot frame a correct node.
type ByzantineFD struct {
	*node.Reactor

	al         *link.AuthLink
	f          int
	suspected  map[node.ID]bool
	complaints map[node.ID]map[node.ID]bool // target -> set of accusers
}

// NewByzantineFD attaches a passive ByzantineFD to r using the shared Authority.
func NewByzantineFD(r *node.Reactor, auth *link.Authority) *ByzantineFD {
	peers := r.Peers()
	fd := &ByzantineFD{
		Reactor:    r,
		al:         link.UseAuth(r, auth),
		f:          (len(peers) - 1) / 3,
		suspected:  make(map[node.ID]bool),
		complaints: make(map[node.ID]map[node.ID]bool),
	}
	r.On(fd.onALDeliver)
	return fd
}

// UseByzantineFD returns the shared ByzantineFD on r.
func UseByzantineFD(r *node.Reactor, auth *link.Authority) *ByzantineFD {
	return r.Use("fd.byzantine", func() *ByzantineFD {
		return NewByzantineFD(r, auth)
	})
}

// IsSuspected reports whether id is currently suspected.
func (b *ByzantineFD) IsSuspected(id node.ID) bool {
	return b.suspected[id]
}

// Complain broadcasts an authenticated accusation about target.
// Target is suspected once f+1 distinct peers accuse it.
func (b *ByzantineFD) Complain(target node.ID) {
	if target == b.ID() || b.suspected[target] {
		return
	}
	b.recordComplaint(target, b.ID())
	msg := byzSuspect{Target: target}
	for _, p := range b.Peers() {
		if p != b.ID() {
			b.al.Send(p, msg)
		}
	}
}

func (b *ByzantineFD) onALDeliver(ev link.ALDeliver) {
	msg, ok := ev.Payload.(byzSuspect)
	if !ok {
		return
	}
	b.recordComplaint(msg.Target, ev.From)
}

func (b *ByzantineFD) recordComplaint(target, from node.ID) {
	if target == b.ID() || b.suspected[target] {
		return
	}
	if b.complaints[target] == nil {
		b.complaints[target] = make(map[node.ID]bool)
	}
	b.complaints[target][from] = true
	if len(b.complaints[target]) >= b.f+1 {
		b.suspected[target] = true
		b.Emit(Suspect{ID: target})
	}
}
