package link

import "dist/node"

// Link is a point-to-point communication abstraction used by higher-level algorithms.
type Link interface {
	Send(to node.ID, msgType string, payload any) []node.Message
	Deliver(msg node.Message) (node.Message, bool)
	Tick() []node.Message
	OnRecovery() []node.Message
}
