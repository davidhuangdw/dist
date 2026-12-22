package sim

import "dist/node"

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
