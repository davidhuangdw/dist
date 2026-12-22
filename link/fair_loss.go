package link

import "dist/node"

// FLDeliver is emitted when FairLossLink receives a raw message.
type FLDeliver struct {
	From    node.ID
	Payload any
}

// FairLossLink models an unreliable point-to-point link.
//
// Model: crash-stop (fair-loss links).
//
// Properties:
//   - Fair-loss: if a correct node sends m infinitely often, a correct destination delivers m infinitely often.
//   - Finite duplication: if m is sent finitely often, it is delivered finitely often.
//   - No creation: every delivered message was previously sent.
type FairLossLink struct {
	*node.Reactor
}

// NewFairLossLink attaches a FairLossLink to r.
func NewFairLossLink(r *node.Reactor) *FairLossLink {
	fl := &FairLossLink{Reactor: r}
	r.On(fl.onNetDeliver)
	return fl
}

// UseFairLoss returns the shared FairLossLink on r.
func UseFairLoss(r *node.Reactor) *FairLossLink {
	return r.Use("link.fairloss", func() *FairLossLink {
		return NewFairLossLink(r)
	})
}

func (f *FairLossLink) Send(to node.ID, payload any) {
	f.Emit(node.NetSend{Msg: node.Message{
		From:    f.ID(),
		To:      to,
		Payload: payload,
	}})
}

func (f *FairLossLink) onNetDeliver(ev node.NetDeliver) {
	f.Emit(FLDeliver{From: ev.Msg.From, Payload: ev.Msg.Payload})
}
