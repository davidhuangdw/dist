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
		MaxDelay: 1,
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

// Cluster coordinates nodes, logical ticks, crashes, and the virtual network.
type Cluster struct {
	Tick    int
	Nodes   map[node.ID]node.Node
	Net     *Network
	crashed map[node.ID]bool
	order   []node.ID
}

// NewCluster creates a deterministic cluster with seed.
func NewCluster(seed int64) *Cluster {
	return &Cluster{
		Nodes:   make(map[node.ID]node.Node),
		Net:     NewNetwork(seed),
		crashed: make(map[node.ID]bool),
	}
}

// Add registers n in the cluster.
func (c *Cluster) Add(n node.Node) {
	id := n.ID()
	if _, exists := c.Nodes[id]; !exists {
		c.order = append(c.order, id)
	}
	c.Nodes[id] = n
}

// Send injects msgs at the current tick.
func (c *Cluster) Send(msgs ...node.Message) {
	for _, msg := range msgs {
		c.Net.Send(c.Tick, msg)
	}
}

// Crash stops id from receiving ticks and messages.
func (c *Cluster) Crash(id node.ID) {
	c.crashed[id] = true
}

// Recover restores id and invokes node.Recoverable.OnRecovery if implemented.
func (c *Cluster) Recover(id node.ID) {
	delete(c.crashed, id)
	if r, ok := c.Nodes[id].(node.Recoverable); ok {
		c.Send(r.OnRecovery()...)
	}
}

// IsCrashed reports whether id is crashed.
func (c *Cluster) IsCrashed(id node.ID) bool {
	return c.crashed[id]
}

// Partition bidirectionally blocks traffic between groupA and groupB.
func (c *Cluster) Partition(groupA, groupB []node.ID) {
	c.Net.Partition(groupA, groupB)
}

// Heal clears all partitions.
func (c *Cluster) Heal() {
	c.Net.Heal()
}

// Step advances Tick by 1, ticks live nodes, and delivers ready messages.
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

// Run advances the simulation by ticks steps.
func (c *Cluster) Run(ticks int) {
	for i := 0; i < ticks; i++ {
		c.Step()
	}
}

// RunUntilIdle steps until no messages are in flight or maxTicks is reached.
func (c *Cluster) RunUntilIdle(maxTicks int) bool {
	for i := 0; i < maxTicks; i++ {
		c.Step()
		if c.Net.InFlight() == 0 {
			return true
		}
	}
	return c.Net.InFlight() == 0
}
