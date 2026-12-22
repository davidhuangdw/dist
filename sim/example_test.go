package sim_test

import (
	"testing"

	"dist/node"
	"dist/sim"
)

type ping struct{}
type pong struct{}

// echoNode is a minimal example node that replies pong to every ping.
type echoNode struct {
	id        node.ID
	pongsSeen []node.ID
}

func (e *echoNode) ID() node.ID { return e.id }

func (e *echoNode) Tick() []node.Message { return nil }

func (e *echoNode) Step(msg node.Message) []node.Message {
	switch msg.Payload.(type) {
	case ping:
		return []node.Message{{
			From:    e.id,
			To:      msg.From,
			Payload: pong{},
		}}
	case pong:
		e.pongsSeen = append(e.pongsSeen, msg.From)
	}
	return nil
}

func TestPingPongWithPartitionAndCrash(t *testing.T) {
	c := sim.NewCluster(42)
	a := &echoNode{id: "A"}
	b := &echoNode{id: "B"}
	c.Add(a)
	c.Add(b)

	// 1. Normal ping/pong delivery
	c.Send(node.Message{From: "A", To: "B", Payload: ping{}})
	if !c.RunUntilIdle(10) {
		t.Fatalf("network did not become idle")
	}
	if len(a.pongsSeen) != 1 || a.pongsSeen[0] != "B" {
		t.Fatalf("expected pong from B, got %v", a.pongsSeen)
	}

	// 2. Partition blocks traffic until healed
	c.Partition([]node.ID{"A"}, []node.ID{"B"})
	c.Send(node.Message{From: "A", To: "B", Payload: ping{}})
	c.Run(5)
	if len(a.pongsSeen) != 1 {
		t.Fatalf("expected pong to be blocked during partition, got %v", a.pongsSeen)
	}

	c.Heal()
	c.Send(node.Message{From: "A", To: "B", Payload: ping{}})
	if !c.RunUntilIdle(10) {
		t.Fatalf("network did not become idle after heal")
	}
	if len(a.pongsSeen) != 2 {
		t.Fatalf("expected 2 pongs after heal, got %v", a.pongsSeen)
	}

	// 3. Crashed node ignores incoming messages
	c.Crash("B")
	c.Send(node.Message{From: "A", To: "B", Payload: ping{}})
	c.Run(5)
	if len(a.pongsSeen) != 2 {
		t.Fatalf("expected no pong from crashed node B, got %v", a.pongsSeen)
	}
}
