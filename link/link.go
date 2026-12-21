package link

import "dist/node"

// Link is a point-to-point link attached to a node.Reactor.
type Link interface {
	node.Node
	Send(to node.ID, msgType string, payload any)
}
