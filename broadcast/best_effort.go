package broadcast

import (
	"dist/link"
	"dist/node"
)

type bebEnvelope struct {
	payload any
}

// BEBDeliver is emitted when BestEffortBr delivers a message.
type BEBDeliver struct {
	From    node.ID
	Payload any
}

// BestEffortBr implements best-effort broadcast over a shared PerfectLink.
//
// Model: crash-stop.
// Uses: PerfectLink (shared via node.Reactor).
//
// Properties:
//   - Validity: if a correct node broadcasts m, every correct node delivers m.
//   - No duplication: no message is delivered more than once.
//   - No creation: every delivered message was previously broadcast.
type BestEffortBr struct {
	*node.Reactor

	pl *link.PerfectLink
}

// NewBestEffortBr attaches a BestEffortBr to r.
func NewBestEffortBr(r *node.Reactor) *BestEffortBr {
	b := &BestEffortBr{
		Reactor: r,
		pl:      link.UsePerfect(r),
	}
	r.On(b.onPLDeliver)
	return b
}

// UseBestEffortBr returns the shared BestEffortBr on r.
func UseBestEffortBr(r *node.Reactor) *BestEffortBr {
	return r.Use("broadcast.beb", func() *BestEffortBr {
		return NewBestEffortBr(r)
	})
}

// Broadcast sends payload to all peers.
func (b *BestEffortBr) Broadcast(payload any) {
	env := bebEnvelope{payload: payload}
	for _, p := range b.Peers() {
		b.pl.Send(p, env)
	}
}

func (b *BestEffortBr) onPLDeliver(ev link.PLDeliver) {
	env, ok := ev.Payload.(bebEnvelope)
	if !ok {
		return
	}
	b.Emit(BEBDeliver{From: ev.From, Payload: env.payload})
}
