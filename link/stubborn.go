package link

import (
	"maps"
	"slices"
	"strconv"

	"dist/node"
)

// MsgStubbornAck acknowledges a StubbornLink message.
const MsgStubbornAck = "sl_ack"

// SLDeliver is emitted when StubbornLink delivers a message.
type SLDeliver struct {
	Msg node.Message
}

type slEnvelope struct {
	id      string
	payload any
}

const defaultRetryInterval = 3

// StubbornLink retransmits unacknowledged messages over a shared FairLossLink.
//
// Model: crash-stop.
// Uses: FairLossLink (shared via node.Reactor).
//
// Properties:
//   - Stubborn delivery: if a correct node sends m to a correct destination, it is delivered until acknowledged.
//   - No creation: every delivered message was previously sent.
type StubbornLink struct {
	*node.Reactor

	fl   *FairLossLink
	tick int
	seq  int
	sent map[string]node.Message
}

// NewStubbornLink attaches a StubbornLink to r.
func NewStubbornLink(r *node.Reactor) *StubbornLink {
	sl := &StubbornLink{
		Reactor: r,
		fl:      UseFairLoss(r),
		sent:    make(map[string]node.Message),
	}
	r.On(sl.onFLDeliver)
	r.On(sl.onTick)
	return sl
}

// UseStubborn returns the shared StubbornLink on r.
func UseStubborn(r *node.Reactor) *StubbornLink {
	return r.Use("link.stubborn", func() *StubbornLink {
		return NewStubbornLink(r)
	})
}

func (s *StubbornLink) Send(to node.ID, msgType string, payload any) {
	s.seq++
	id := string(s.ID()) + "-" + strconv.Itoa(s.seq)
	env := slEnvelope{id: id, payload: payload}
	s.sent[id] = node.Message{
		From:    s.ID(),
		To:      to,
		Type:    msgType,
		Payload: env,
	}
	s.fl.Send(to, msgType, env)
}

func (s *StubbornLink) onFLDeliver(ev FLDeliver) {
	raw := ev.Msg
	if raw.Type == MsgStubbornAck {
		if id, ok := raw.Payload.(string); ok {
			delete(s.sent, id)
		}
		return
	}
	env, ok := raw.Payload.(slEnvelope)
	if !ok {
		s.Emit(SLDeliver{Msg: raw})
		return
	}
	s.fl.Send(raw.From, MsgStubbornAck, env.id)
	raw.Payload = env.payload
	s.Emit(SLDeliver{Msg: raw})
}

func (s *StubbornLink) onTick(node.Tick) {
	s.tick++
	if len(s.sent) == 0 || s.tick%defaultRetryInterval != 0 {
		return
	}
	ids := slices.Sorted(maps.Keys(s.sent)) // sorted for test determinism
	for _, id := range ids {
		msg := s.sent[id]
		s.fl.Send(msg.To, msg.Type, msg.Payload)
	}
}
