package link

import "dist/node"

// FairLossLink models an unreliable point-to-point link.
//
// Model: crash-stop (fair-loss links).
//
// Properties:
//   - Fair-loss: if a correct node sends m infinitely often, a correct destination delivers m infinitely often.
//   - Finite duplication: if m is sent finitely often, it is delivered finitely often.
//   - No creation: every delivered message was previously sent.
type FairLossLink struct {
	id node.ID
}

// NewFairLossLink creates a FairLossLink for node id.
func NewFairLossLink(id node.ID) *FairLossLink {
	return &FairLossLink{id: id}
}

func (f *FairLossLink) Send(to node.ID, msgType string, payload any) []node.Message {
	return []node.Message{{
		From:    f.id,
		To:      to,
		Type:    msgType,
		Payload: payload,
	}}
}

func (f *FairLossLink) Deliver(msg node.Message) (node.Message, bool) {
	return msg, true
}

func (f *FairLossLink) Tick() []node.Message {
	return nil
}

func (f *FairLossLink) OnRecovery() []node.Message {
	return nil
}
