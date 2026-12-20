package broadcast_test

import (
	"testing"

	"dist/broadcast"
	"dist/node"
	"dist/sim"
)

func TestStubbornBroadcastRecoversAfterPartition(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	c := sim.NewCluster(1)

	nodes := make(map[node.ID]*broadcast.StubbornBroadcastNode, len(peers))
	for _, id := range peers {
		n := broadcast.NewStubbornBroadcastNode(id, peers)
		nodes[id] = n
		c.Add(n)
	}

	// Block A -> C before the initial broadcast.
	c.Net.BlockLink("A", "C")
	c.Send(nodes["A"].Broadcast("event-1")...)
	c.Run(4)

	if len(nodes["B"].Delivered) == 0 {
		t.Fatalf("expected B to receive message before heal")
	}
	if len(nodes["C"].Delivered) != 0 {
		t.Fatalf("expected C not to receive message while blocked, got %v", nodes["C"].Delivered)
	}

	// After healing, periodic retransmission delivers the message to C.
	c.Heal()
	c.Run(4)

	if len(nodes["C"].Delivered) != 1 {
		t.Fatalf("expected C to deliver message exactly once after heal, got %d", len(nodes["C"].Delivered))
	}
	if nodes["C"].Delivered[0].Payload != "event-1" || nodes["C"].Delivered[0].Origin != "A" {
		t.Fatalf("unexpected message delivered to C: %+v", nodes["C"].Delivered[0])
	}
}

func TestStubbornBroadcastEventuallyDeliversWithDropRate(t *testing.T) {
	peers := []node.ID{"A", "B"}
	c := sim.NewCluster(42)
	c.Net.DropRate = 0.5

	nodes := make(map[node.ID]*broadcast.StubbornBroadcastNode, len(peers))
	for _, id := range peers {
		n := broadcast.NewStubbornBroadcastNode(id, peers)
		nodes[id] = n
		c.Add(n)
	}

	c.Send(nodes["A"].Broadcast("lossy")...)
	c.Run(30)

	if c.Net.Dropped == 0 {
		t.Fatalf("expected at least one packet drop with DropRate=0.5")
	}
	if len(nodes["B"].Delivered) == 0 {
		t.Fatalf("expected B to eventually deliver message despite 50%% packet loss")
	}
}

func TestStubbornBroadcastOnRecovery(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	c := sim.NewCluster(7)

	nodes := make(map[node.ID]*broadcast.StubbornBroadcastNode, len(peers))
	for _, id := range peers {
		n := broadcast.NewStubbornBroadcastNode(id, peers)
		nodes[id] = n
		c.Add(n)
	}

	// C is crashed when A broadcasts; A then crashes as well.
	c.Crash("C")
	c.Send(nodes["A"].Broadcast("persisted")...)
	c.RunUntilIdle(5)
	c.Crash("A")

	if len(nodes["C"].Delivered) != 0 {
		t.Fatalf("expected C not to receive while crashed")
	}

	// Recover both nodes; Cluster.Recover invokes A.OnRecovery().
	c.Recover("C")
	c.Recover("A")
	c.RunUntilIdle(5)

	if len(nodes["C"].Delivered) == 0 {
		t.Fatalf("expected C to receive message after A recovered")
	}
	if nodes["C"].Delivered[0].Payload != "persisted" {
		t.Fatalf("unexpected payload delivered to C: %+v", nodes["C"].Delivered[0])
	}
}
