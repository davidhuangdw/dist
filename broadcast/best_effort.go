package broadcast

import (
	"strconv"

	"dist/link"
	"dist/node"
)

// MsgBEBDeliver carries a best-effort broadcast message.
const MsgBEBDeliver = "beb_deliver"

// BEBMessage wraps a broadcast payload with a unique ID and origin.
type BEBMessage struct {
	ID      string
	Origin  node.ID
	Payload any
}

// BEBNode implements best-effort broadcast over a PerfectLink.
//
// Model: crash-stop.
//
// Properties:
//   - Validity: if a correct node broadcasts m, every correct node delivers m.
//   - No duplication: no message is delivered more than once.
//   - No creation: every delivered message was previously broadcast.
type BEBNode struct {
	id        node.ID
	peers     []node.ID
	link      link.Link
	seq       int
	Delivered []BEBMessage
}

// NewBEBNode creates a BEBNode backed by a PerfectLink.
func NewBEBNode(id node.ID, peers []node.ID) *BEBNode {
	return &BEBNode{
		id:    id,
		peers: peers,
		link:  link.NewPerfectLink(id),
	}
}

func (b *BEBNode) ID() node.ID {
	return b.id
}

func (b *BEBNode) Tick() []node.Message {
	return b.link.Tick()
}

// Broadcast returns MsgBEBDeliver messages for all peers.
func (b *BEBNode) Broadcast(payload any) []node.Message {
	b.seq++
	bm := BEBMessage{
		ID:      string(b.id) + "-" + strconv.Itoa(b.seq),
		Origin:  b.id,
		Payload: payload,
	}
	out := make([]node.Message, 0, len(b.peers))
	for _, p := range b.peers {
		out = append(out, b.link.Send(p, MsgBEBDeliver, bm)...)
	}
	return out
}

func (b *BEBNode) Step(msg node.Message) []node.Message {
	if msg.Type != MsgBEBDeliver {
		return nil
	}
	delivered, ok := b.link.Deliver(msg)
	if !ok {
		return nil
	}
	if bm, ok := delivered.Payload.(BEBMessage); ok {
		b.Delivered = append(b.Delivered, bm)
	}
	return nil
}
