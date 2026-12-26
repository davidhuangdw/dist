package broadcast

import (
	"math/rand"
	"strconv"

	"dist/link"
	"dist/node"
)

const defaultMaxRounds = 3

// PBDeliver is emitted when ProbBr delivers a message.
type PBDeliver struct {
	From    node.ID
	Payload any
}

type pbEnvelope struct {
	id      string
	origin  node.ID
	payload any
	round   int // remaining gossip hops (TTL)
}

// ProbBr implements eager probabilistic (gossip) broadcast with bounded rounds
// (CGR Algorithm 3.16) over FairLossLink.
//
// Model: crash-stop (unreliable links).
// Uses: FairLossLink (shared via node.Reactor).
//
// Properties:
//   - No duplication: each message ID is delivered at most once per node.
//   - No creation: every delivered message was previously broadcast.
//   - Probabilistic validity/agreement: each hop decrements round until 0;
//     individual nodes may still miss messages under high loss or small fanout.
type ProbBr struct {
	*node.Reactor

	fl        *link.FairLossLink
	rng       *rand.Rand
	fanout    int
	maxRounds int
	seq       int
	seen      map[string]bool
}

// NewProbBr attaches a ProbBr to r with the given gossip fanout and PRNG seed.
func NewProbBr(r *node.Reactor, fanout int, seed int64) *ProbBr {
	if fanout <= 0 {
		fanout = 2
	}
	b := &ProbBr{
		Reactor:   r,
		fl:        link.UseFairLoss(r),
		rng:       rand.New(rand.NewSource(seed)),
		fanout:    fanout,
		maxRounds: defaultMaxRounds,
		seen:      make(map[string]bool),
	}
	r.On(b.onFLDeliver)
	return b
}

// UseProbBr returns the shared ProbBr on r.
func UseProbBr(r *node.Reactor, fanout int, seed int64) *ProbBr {
	return r.Use("broadcast.prob", func() *ProbBr {
		return NewProbBr(r, fanout, seed)
	})
}

// Broadcast delivers payload locally and gossips it for maxRounds hops.
func (b *ProbBr) Broadcast(payload any) {
	b.seq++
	env := pbEnvelope{
		id:      string(b.ID()) + "-" + strconv.Itoa(b.seq),
		origin:  b.ID(),
		payload: payload,
		round:   b.maxRounds,
	}
	b.seen[env.id] = true
	b.Emit(PBDeliver{From: env.origin, Payload: env.payload})
	b.gossip(env)
}

func (b *ProbBr) onFLDeliver(ev link.FLDeliver) {
	env, ok := ev.Payload.(pbEnvelope)
	if !ok {
		return
	}
	if !b.seen[env.id] {
		b.seen[env.id] = true
		b.Emit(PBDeliver{From: env.origin, Payload: env.payload})
	}
	if env.round > 1 {
		env.round--
		b.gossip(env)
	}
}

func (b *ProbBr) gossip(env pbEnvelope) {
	peers := b.Peers()
	sent := 0
	for _, idx := range b.rng.Perm(len(peers)) {
		if sent >= b.fanout {
			return
		}
		if p := peers[idx]; p != b.ID() {
			b.fl.Send(p, env)
			sent++
		}
	}
}
