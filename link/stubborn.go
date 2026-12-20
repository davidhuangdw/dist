package link

import (
	"strconv"

	"dist/node"
)

// MsgStubbornAck acknowledges receipt of a StubbornLink message.
const MsgStubbornAck = "sl_ack"

type slEnvelope struct {
	id      string
	payload any
}

const defaultRetryInterval = 3

// StubbornLink retransmits unacknowledged messages over a FairLossLink.
//
// Model: crash-recovery.
//
// Properties:
//   - Stubborn delivery: if a correct node sends m to a correct destination, it is delivered until acknowledged.
//   - No creation: every delivered message was previously sent.
type StubbornLink struct {
	id    node.ID
	fl    *FairLossLink
	tick  int
	seq   int
	sent  map[string]node.Message
	order []string
}

// NewStubbornLink creates a StubbornLink for node id.
func NewStubbornLink(id node.ID) *StubbornLink {
	return &StubbornLink{
		id:   id,
		fl:   NewFairLossLink(id),
		sent: make(map[string]node.Message),
	}
}

func (s *StubbornLink) Send(to node.ID, msgType string, payload any) []node.Message {
	s.seq++
	id := string(s.id) + "-" + strconv.Itoa(s.seq)
	out := s.fl.Send(to, msgType, slEnvelope{id: id, payload: payload})
	s.sent[id] = out[0]
	s.order = append(s.order, id)
	return out
}

// Ack returns an acknowledgment message for an incoming StubbornLink message.
func (s *StubbornLink) Ack(msg node.Message) []node.Message {
	env, ok := msg.Payload.(slEnvelope)
	if !ok {
		return nil
	}
	return s.fl.Send(msg.From, MsgStubbornAck, env.id)
}

func (s *StubbornLink) Deliver(msg node.Message) (node.Message, bool) {
	raw, ok := s.fl.Deliver(msg)
	if !ok {
		return node.Message{}, false
	}
	if raw.Type == MsgStubbornAck {
		if id, ok := raw.Payload.(string); ok {
			delete(s.sent, id)
		}
		return node.Message{}, false
	}
	env, ok := raw.Payload.(slEnvelope)
	if !ok {
		return raw, true
	}
	raw.Payload = env.payload
	return raw, true
}

func (s *StubbornLink) Tick() []node.Message {
	s.tick++
	if len(s.sent) == 0 || s.tick%defaultRetryInterval != 0 {
		return nil
	}
	return s.pending()
}

func (s *StubbornLink) OnRecovery() []node.Message {
	return s.pending()
}

func (s *StubbornLink) pending() []node.Message {
	if len(s.sent) == 0 {
		return nil
	}
	out := make([]node.Message, 0, len(s.sent))
	alive := s.order[:0]
	for _, id := range s.order {
		if msg, ok := s.sent[id]; ok {
			out = append(out, msg)
			alive = append(alive, id)
		}
	}
	s.order = alive
	return out
}
