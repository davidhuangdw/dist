package broadcast

import (
	"strconv"

	"dist/link"
	"dist/node"
)

// MsgBEBDeliver carries a best-effort broadcast message.
const MsgBEBDeliver = "beb_deliver"

// BEBMessage wraps a broadcast payload and is emitted on delivery.
type BEBMessage struct {
	ID      string
	Origin  node.ID
	Payload any
}

// BEBNode implements best-effort broadcast over a shared PerfectLink.
//
// Model: crash-stop.
// Uses: PerfectLink (shared via node.Reactor).
//
// Properties:
//   - Validity: if a correct node broadcasts m, every correct node delivers m.
//   - No duplication: no message is delivered more than once.
//   - No creation: every delivered message was previously broadcast.
type BEBNode struct {
	*node.Reactor

	pl        *link.PerfectLink
	seq       int
	Delivered []BEBMessage
}

// NewBEBNode attaches a BEBNode to r.
func NewBEBNode(r *node.Reactor) *BEBNode {
	b := &BEBNode{
		Reactor: r,
		pl:      link.UsePerfect(r),
	}
	r.On(b.onPLDeliver)
	return b
}

// UseBEB returns the shared BEBNode on r.
func UseBEB(r *node.Reactor) *BEBNode {
	return r.Use("broadcast.beb", func() *BEBNode {
		return NewBEBNode(r)
	})
}

// Broadcast sends payload to all peers.
func (b *BEBNode) Broadcast(payload any) {
	b.seq++
	bm := BEBMessage{
		ID:      string(b.ID()) + "-" + strconv.Itoa(b.seq),
		Origin:  b.ID(),
		Payload: payload,
	}
	for _, p := range b.Peers() {
		b.pl.Send(p, MsgBEBDeliver, bm)
	}
}

func (b *BEBNode) onPLDeliver(ev link.PLDeliver) {
	msg := ev.Msg
	if msg.Type != MsgBEBDeliver {
		return
	}
	if bm, ok := msg.Payload.(BEBMessage); ok {
		b.Delivered = append(b.Delivered, bm)
		b.Emit(bm)
	}
}
