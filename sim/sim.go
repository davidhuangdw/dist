package sim

import (
	"math/rand"

	"dist/node"
)

type envelope struct {
	msg       node.Message
	deliverAt int
}

// Network simulates an unreliable, asynchronous message-passing network
// driven by a logical tick clock and a deterministic PRNG.
type Network struct {
	rng      *rand.Rand
	inFlight []envelope
	blocked  map[node.ID]map[node.ID]bool

	// DropRate is the probability [0, 1] that a newly sent message is dropped.
	DropRate float64
	// Dropped counts messages dropped by partitions, link blocks, or DropRate.
	Dropped int
	// MinDelay and MaxDelay control message delivery latency in ticks.
	// If MaxDelay < MinDelay, MinDelay is used. Defaults to 1 when both are 0.
	MinDelay int
	MaxDelay int
}

// NewNetwork creates a deterministic virtual network seeded with seed.
func NewNetwork(seed int64) *Network {
	return &Network{
		rng:      rand.New(rand.NewSource(seed)),
		blocked:  make(map[node.ID]map[node.ID]bool),
		MinDelay: 1,
		MaxDelay: 1,
	}
}

// Send enqueues a message at the given logical tick, applying drop and partition rules.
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

// PopReady removes and returns all messages whose delivery tick is <= now.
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

// Partition blocks messages between every node in groupA and every node in groupB (bidirectionally).
func (n *Network) Partition(groupA, groupB []node.ID) {
	for _, a := range groupA {
		for _, b := range groupB {
			n.block(a, b)
			n.block(b, a)
		}
	}
}

// BlockLink drops all future messages from src to dst (unidirectional).
func (n *Network) BlockLink(src, dst node.ID) {
	n.block(src, dst)
}

// Heal removes all network partitions and link blocks.
func (n *Network) Heal() {
	n.blocked = make(map[node.ID]map[node.ID]bool)
}

// InFlight returns the number of messages currently in transit.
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

// Cluster orchestrates simulated nodes, logical time, crashes, and the virtual network.
type Cluster struct {
	Tick    int
	Nodes   map[node.ID]node.Node
	Net     *Network
	crashed map[node.ID]bool
	order   []node.ID
}

// NewCluster creates a deterministic cluster with the given PRNG seed.
func NewCluster(seed int64) *Cluster {
	return &Cluster{
		Nodes:   make(map[node.ID]node.Node),
		Net:     NewNetwork(seed),
		crashed: make(map[node.ID]bool),
	}
}

// Add registers a node in the cluster.
func (c *Cluster) Add(n node.Node) {
	id := n.ID()
	if _, exists := c.Nodes[id]; !exists {
		c.order = append(c.order, id)
	}
	c.Nodes[id] = n
}

// Send injects messages into the virtual network at the current tick.
func (c *Cluster) Send(msgs ...node.Message) {
	for _, msg := range msgs {
		c.Net.Send(c.Tick, msg)
	}
}

// Crash marks a node as crashed so it stops receiving ticks and messages.
func (c *Cluster) Crash(id node.ID) {
	c.crashed[id] = true
}

// Recover brings a crashed node back online.
// If the node implements node.Recoverable, its OnRecovery hook is invoked and
// any returned messages are injected into the network.
func (c *Cluster) Recover(id node.ID) {
	delete(c.crashed, id)
	if r, ok := c.Nodes[id].(node.Recoverable); ok {
		c.Send(r.OnRecovery()...)
	}
}

// IsCrashed reports whether the given node is currently crashed.
func (c *Cluster) IsCrashed(id node.ID) bool {
	return c.crashed[id]
}

// Partition blocks bidirectional communication between groupA and groupB.
func (c *Cluster) Partition(groupA, groupB []node.ID) {
	c.Net.Partition(groupA, groupB)
}

// Heal removes all network partitions.
func (c *Cluster) Heal() {
	c.Net.Heal()
}

// Step advances logical time by 1 tick, ticks all live nodes, and delivers ready messages.
func (c *Cluster) Step() {
	c.Tick++

	for _, id := range c.order {
		if c.crashed[id] {
			continue
		}
		out := c.Nodes[id].Tick()
		c.Send(out...)
	}

	for _, msg := range c.Net.PopReady(c.Tick) {
		if c.crashed[msg.To] {
			continue
		}
		n, ok := c.Nodes[msg.To]
		if !ok {
			continue
		}
		out := n.Step(msg)
		c.Send(out...)
	}
}

// Run advances the simulation by the specified number of ticks.
func (c *Cluster) Run(ticks int) {
	for i := 0; i < ticks; i++ {
		c.Step()
	}
}

// RunUntilIdle advances the simulation until no messages are in flight
// or maxTicks is reached. It returns true if the network became idle.
func (c *Cluster) RunUntilIdle(maxTicks int) bool {
	for i := 0; i < maxTicks; i++ {
		c.Step()
		if c.Net.InFlight() == 0 {
			return true
		}
	}
	return c.Net.InFlight() == 0
}
