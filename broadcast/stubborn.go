package broadcast

import (
	"strconv"

	"dist/link"
	"dist/node"
)

// MsgSBDeliver carries a stubborn broadcast message.
const MsgSBDeliver = "sb_deliver"

// SBMessage wraps a stubborn broadcast payload with a unique ID and origin.
type SBMessage struct {
	ID      string
	Origin  node.ID
	Payload any
}

// StubbornBroadcastNode implements stubborn broadcast over a LoggedPerfectLink.
//
// Model: crash-recovery.
//
// Properties:
//   - Best-effort validity (via retransmission on Tick and OnRecovery).
//   - No duplication: each message ID is delivered at most once per node.
//   - No creation: every delivered message was previously broadcast.
type StubbornBroadcastNode struct {
	id        node.ID
	peers     []node.ID
	link      link.Link
	seq       int
	Delivered []SBMessage
}

// NewStubbornBroadcastNode creates a StubbornBroadcastNode backed by a LoggedPerfectLink.
func NewStubbornBroadcastNode(id node.ID, peers []node.ID) *StubbornBroadcastNode {
	return &StubbornBroadcastNode{
		id:    id,
		peers: peers,
		link:  link.NewLoggedPerfectLink(id),
	}
}

func (s *StubbornBroadcastNode) ID() node.ID {
	return s.id
}

// Broadcast records payload and sends it to all peers.
func (s *StubbornBroadcastNode) Broadcast(payload any) []node.Message {
	s.seq++
	sm := SBMessage{
		ID:      string(s.id) + "-" + strconv.Itoa(s.seq),
		Origin:  s.id,
		Payload: payload,
	}
	out := make([]node.Message, 0, len(s.peers))
	for _, p := range s.peers {
		out = append(out, s.link.Send(p, MsgSBDeliver, sm)...)
	}
	return out
}

// OnRecovery retransmits all sent messages after restart.
func (s *StubbornBroadcastNode) OnRecovery() []node.Message {
	return s.link.OnRecovery()
}

// Tick periodically retransmits all sent messages to all peers.
func (s *StubbornBroadcastNode) Tick() []node.Message {
	return s.link.Tick()
}

func (s *StubbornBroadcastNode) Step(msg node.Message) []node.Message {
	if msg.Type != MsgSBDeliver {
		return nil
	}
	delivered, ok := s.link.Deliver(msg)
	if !ok {
		return nil
	}
	if sm, ok := delivered.Payload.(SBMessage); ok {
		s.Delivered = append(s.Delivered, sm)
	}
	return nil
}
