package link

import (
	"strconv"

	"dist/node"
)

// PLDeliver is emitted when PerfectLink delivers a deduplicated message.
type PLDeliver struct {
	Msg node.Message
}

type plEnvelope struct {
	id      string
	payload any
}

// PerfectLink builds reliable, deduplicated point-to-point delivery on top of StubbornLink.
//
// Model: crash-stop.
// Uses: StubbornLink (shared via node.Reactor).
//
// Properties:
//   - Reliable delivery: if a correct node sends m to a correct destination, m is eventually delivered.
//   - No duplication: no message is delivered more than once.
//   - No creation: every delivered message was previously sent.
type PerfectLink struct {
	*node.Reactor

	sl        *StubbornLink
	seq       int
	delivered map[string]bool
}

// NewPerfectLink attaches a PerfectLink to r.
func NewPerfectLink(r *node.Reactor) *PerfectLink {
	pl := &PerfectLink{
		Reactor:   r,
		sl:        UseStubborn(r),
		delivered: make(map[string]bool),
	}
	r.On(pl.onSLDeliver)
	return pl
}

// UsePerfect returns the shared PerfectLink on r.
func UsePerfect(r *node.Reactor) *PerfectLink {
	return r.Use("link.perfect", func() *PerfectLink {
		return NewPerfectLink(r)
	})
}

func (p *PerfectLink) Send(to node.ID, msgType string, payload any) {
	p.seq++
	env := plEnvelope{
		id:      string(p.ID()) + "-" + strconv.Itoa(p.seq),
		payload: payload,
	}
	p.sl.Send(to, msgType, env)
}

func (p *PerfectLink) onSLDeliver(ev SLDeliver) {
	raw := ev.Msg
	env, ok := raw.Payload.(plEnvelope)
	if !ok || p.delivered[env.id] {
		return
	}
	p.delivered[env.id] = true
	raw.Payload = env.payload
	p.Emit(PLDeliver{Msg: raw})
}
