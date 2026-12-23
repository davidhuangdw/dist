package leaderelection

import (
	"dist/link"
	"dist/node"
)

const defaultDelta = 4

type heartbeat struct {
	Epoch int
}

// LowerEpochLE implements eventual leader election (◇Ω) in the crash-recovery
// model by trusting the peer with the lowest epoch (ties broken by highest ID).
//
// Model: crash-recovery (partially synchronous system).
// Uses: FairLossLink (shared via node.Reactor).
//
// Properties:
//   - Eventual accuracy: eventually every correct node trusts some correct node.
//   - Eventual agreement: eventually all correct nodes trust the same leader.
type LowerEpochLE struct {
	*node.Reactor

	link       *link.FairLossLink
	epoch      int // durable
	leader     node.ID
	timeout    int
	tick       int
	candidates map[node.ID]int
}

// NewLowerEpochLE attaches a LowerEpochLE to r.
func NewLowerEpochLE(r *node.Reactor) *LowerEpochLE {
	le := &LowerEpochLE{
		Reactor: r,
		link:    link.UseFairLoss(r),
		epoch:   0, // durable
	}
	le.onRecover(node.Recovery{}) // for init
	r.On(le.onTick)
	r.On(le.onRecover)
	r.On(le.onFLDeliver)
	return le
}

// UseLowerEpochLE returns the shared LowerEpochLE on r.
func UseLowerEpochLE(r *node.Reactor) *LowerEpochLE {
	return r.Use("le.lower_epoch", func() *LowerEpochLE {
		return NewLowerEpochLE(r)
	})
}

// Leader returns the currently trusted leader ID.
func (l *LowerEpochLE) Leader() node.ID {
	return l.leader
}

func (l *LowerEpochLE) onRecover(node.Recovery) {
	l.epoch++
	l.tick = 0
	l.timeout = defaultDelta
	l.leader = monoLeader(l.Peers())
	l.candidates = map[node.ID]int{l.ID(): l.epoch}
	if l.leader != "" {
		l.Emit(Trust{ID: l.leader})
	}
	l.broadcast()
}

func (l *LowerEpochLE) onFLDeliver(ev link.FLDeliver) {
	hb, ok := ev.Payload.(heartbeat)
	if !ok {
		return
	}
	if hb.Epoch > l.candidates[ev.From] {
		l.candidates[ev.From] = hb.Epoch
	}
}

func (l *LowerEpochLE) onTick(node.Tick) {
	l.tick++
	if l.tick >= l.timeout {
		l.tick = 0
		l.onTimeout()
	}
	if l.tick%defaultDelta == 0 {
		l.broadcast()
	}
}

func (l *LowerEpochLE) onTimeout() {
	leader := selectLower(l.candidates)
	if leader != "" && leader != l.leader {
		l.leader = leader
		l.timeout += defaultDelta // widen timeout to avoid delay-induced flapping
		l.Emit(Trust{ID: l.leader})
	}

	l.candidates = map[node.ID]int{l.ID(): l.epoch}
}

func (l *LowerEpochLE) broadcast() {
	hb := heartbeat{Epoch: l.epoch}
	for _, p := range l.Peers() {
		if p != l.ID() {
			l.link.Send(p, hb)
		}
	}
}

func selectLower(cand map[node.ID]int) node.ID {
	id, ep := node.ID(""), -1
	for cid, cep := range cand {
		if ep < 0 || cep < ep || (cep == ep && cid > id) {
			id, ep = cid, cep
		}
	}
	return id
}
