package link

import (
	"strconv"

	"dist/node"
)

type plEnvelope struct {
	id      string
	payload any
}

// PerfectLink builds reliable, deduplicated point-to-point delivery on top of StubbornLink.
//
// Model: crash-stop.
//
// Properties:
//   - Reliable delivery: if a correct node sends m to a correct destination, m is eventually delivered.
//   - No duplication: no message is delivered more than once.
//   - No creation: every delivered message was previously sent.
type PerfectLink struct {
	id        node.ID
	sl        *StubbornLink
	seq       int
	delivered map[string]bool
}

// NewPerfectLink creates a PerfectLink for node id.
func NewPerfectLink(id node.ID) *PerfectLink {
	return &PerfectLink{
		id:        id,
		sl:        NewStubbornLink(id),
		delivered: make(map[string]bool),
	}
}

func (p *PerfectLink) Send(to node.ID, msgType string, payload any) []node.Message {
	p.seq++
	env := plEnvelope{
		id:      string(p.id) + "-" + strconv.Itoa(p.seq),
		payload: payload,
	}
	return p.sl.Send(to, msgType, env)
}

func (p *PerfectLink) Deliver(msg node.Message) (node.Message, bool) {
	raw, ok := p.sl.Deliver(msg)
	if !ok {
		return node.Message{}, false
	}
	env, ok := raw.Payload.(plEnvelope)
	if !ok || p.delivered[env.id] {
		return node.Message{}, false
	}
	p.delivered[env.id] = true
	raw.Payload = env.payload
	return raw, true
}

func (p *PerfectLink) Tick() []node.Message {
	return p.sl.Tick()
}

func (p *PerfectLink) OnRecovery() []node.Message {
	return p.sl.OnRecovery()
}
