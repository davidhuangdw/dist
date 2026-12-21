package broadcast

import "dist/node"

type Broadcaster interface {
	node.Node
	Broadcast(payload any)
}
