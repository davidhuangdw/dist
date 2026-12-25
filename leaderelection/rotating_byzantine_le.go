package leaderelection

import (
	"slices"

	"dist/link"
	"dist/node"
)

type rbleComplaint struct {
	Round int
}

// RotatingByzantineLE implements rotating Byzantine leader election over AuthLink
// using a bounded O(N) highest-round map per sender.
//
// Model: Byzantine (n >= 3f+1, at most f faulty nodes).
// Uses: AuthLink (shared via node.Reactor).
//
// Properties:
//   - Agreement: all correct nodes rotate through peers in the same deterministic round order.
//   - Anti-slander / DoS safety: up to f Byzantine nodes (even sending round = ∞) cannot
//     amplify, advance rounds, or grow memory beyond O(N).
//   - Liveness & catch-up: the (f+1)-th highest complaint amplifies; the (2f+1)-th advances.
//     Out-of-order higher-round complaints are handled without unbounded buffering.
//
// Notes (vs. ByzantineLE):
//   - Tolerates false accusations: rotated-out peers are never blacklisted and return in later rounds.
//   - Two-phase threshold (>f amplify, >2f advance): prevents round splits and fits BFT view-change.
type RotatingByzantineLE struct {
	*node.Reactor

	al      *link.AuthLink
	ring    []node.ID
	f       int
	round   int
	highest map[node.ID]int // sender -> highest round complained (O(N) space)
}

// NewRotatingByzantineLE attaches a RotatingByzantineLE to r.
func NewRotatingByzantineLE(r *node.Reactor, auth *link.Authority) *RotatingByzantineLE {
	ring := slices.Clone(r.Peers())
	slices.Sort(ring)

	le := &RotatingByzantineLE{
		Reactor: r,
		al:      link.UseAuth(r, auth),
		ring:    ring,
		f:       (len(ring) - 1) / 3,
		round:   1,
		highest: make(map[node.ID]int, len(ring)),
	}
	r.On(le.onALDeliver)
	if leader := le.Leader(); leader != "" {
		r.Emit(Trust{ID: leader})
	}
	return le
}

// UseRotatingByzantineLE returns the shared RotatingByzantineLE on r.
func UseRotatingByzantineLE(r *node.Reactor, auth *link.Authority) *RotatingByzantineLE {
	return r.Use("le.rotating_byzantine", func() *RotatingByzantineLE {
		return NewRotatingByzantineLE(r, auth)
	})
}

// Round returns the current rotation round (1-indexed).
func (b *RotatingByzantineLE) Round() int {
	return b.round
}

// Leader returns the deterministic leader for the current round.
func (b *RotatingByzantineLE) Leader() node.ID {
	if len(b.ring) == 0 {
		return ""
	}
	return b.ring[b.round%len(b.ring)]
}

// Complain broadcasts a complaint for the current round if p is its leader.
func (b *RotatingByzantineLE) Complain(p node.ID) {
	if p != b.Leader() || b.highest[b.ID()] >= b.round {
		return
	}
	b.broadcastComplaint(b.round)
	b.evaluate()
}

func (b *RotatingByzantineLE) onALDeliver(ev link.ALDeliver) {
	msg, ok := ev.Payload.(rbleComplaint)
	if !ok || msg.Round <= b.highest[ev.From] {
		return
	}
	b.highest[ev.From] = msg.Round
	b.evaluate()
}

func (b *RotatingByzantineLE) evaluate() {
	if len(b.ring) == 0 {
		return
	}
	// Find the highest round supported by > f (amplify) and > 2f (advance) peers.
	var amp, adv int
	for target := b.round; ; target++ {
		cnt := b.countAtLeast(target)
		if cnt <= b.f {
			break
		}
		amp = target
		if cnt > 2*b.f {
			adv = target
		}
	}
	// Broadcast only the highest supported round; >= counting covers lower rounds automatically.
	if amp > b.highest[b.ID()] {
		b.broadcastComplaint(amp)
		if b.countAtLeast(amp) > 2*b.f {
			adv = amp
		}
	}
	// > 2f ensures >= f+1 honest senders -> all correct nodes amplify -> all advance.
	if adv >= b.round {
		b.round = adv + 1
		if leader := b.Leader(); leader != "" {
			b.Emit(Trust{ID: leader})
		}
	}
}

func (b *RotatingByzantineLE) countAtLeast(round int) int {
	n := 0
	for _, r := range b.highest {
		if r >= round {
			n++
		}
	}
	return n
}

func (b *RotatingByzantineLE) broadcastComplaint(round int) {
	b.highest[b.ID()] = round
	msg := rbleComplaint{Round: round}
	for _, q := range b.ring {
		if q != b.ID() {
			b.al.Send(q, msg)
		}
	}
}
