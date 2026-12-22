package sim

import (
	"math/rand"

	"dist/node"
)

type envelope struct {
	msg       node.Message
	deliverAt int
}

// Network simulates an unreliable, deterministic message-passing network.
type Network struct {
	rng      *rand.Rand
	inFlight []envelope
	blocked  map[node.ID]map[node.ID]bool

	DropRate float64 // [0, 1]
	Dropped  int     // count dropped by blocks or DropRate
	MinDelay int     // ticks; defaults to 1 if both 0
	MaxDelay int     // ticks; uses MinDelay if < MinDelay
}

// NewNetwork creates a virtual network with seed.
func NewNetwork(seed int64) *Network {
	return &Network{
		rng:      rand.New(rand.NewSource(seed)),
		blocked:  make(map[node.ID]map[node.ID]bool),
		MinDelay: 1,
		MaxDelay: 2,
	}
}

// Send enqueues msg at tick now, applying block and drop rules.
func (n *Network) Send(now int, msg node.Message) {
	if n.isBlocked(msg.From, msg.To) {
		n.Dropped++
		return
	}
	if n.DropRate > 0 && n.rng.Float64() < n.DropRate {
		n.Dropped++
		return
	}
	delay := n.nextDelay()
	n.inFlight = append(n.inFlight, envelope{
		msg:       msg,
		deliverAt: now + delay,
	})
}

// PopReady removes and returns messages due at or before now.
func (n *Network) PopReady(now int) []node.Message {
	var ready []node.Message
	remaining := n.inFlight[:0]
	for _, env := range n.inFlight {
		if env.deliverAt <= now {
			ready = append(ready, env.msg)
		} else {
			remaining = append(remaining, env)
		}
	}
	n.inFlight = remaining
	return ready
}

// Partition bidirectionally blocks traffic between groupA and groupB.
func (n *Network) Partition(groupA, groupB []node.ID) {
	for _, a := range groupA {
		for _, b := range groupB {
			n.block(a, b)
			n.block(b, a)
		}
	}
}

// BlockLink unidirectionally blocks traffic from src to dst.
func (n *Network) BlockLink(src, dst node.ID) {
	n.block(src, dst)
}

// Heal clears all partitions and link blocks.
func (n *Network) Heal() {
	n.blocked = make(map[node.ID]map[node.ID]bool)
}

// InFlight returns the number of messages in transit.
func (n *Network) InFlight() int {
	return len(n.inFlight)
}

func (n *Network) block(src, dst node.ID) {
	if n.blocked[src] == nil {
		n.blocked[src] = make(map[node.ID]bool)
	}
	n.blocked[src][dst] = true
}

func (n *Network) isBlocked(src, dst node.ID) bool {
	if dsts, ok := n.blocked[src]; ok {
		return dsts[dst]
	}
	return false
}

func (n *Network) nextDelay() int {
	minD := n.MinDelay
	maxD := n.MaxDelay
	if minD <= 0 && maxD <= 0 {
		return 1
	}
	if maxD <= minD {
		return minD
	}
	return minD + n.rng.Intn(maxD-minD+1)
}
