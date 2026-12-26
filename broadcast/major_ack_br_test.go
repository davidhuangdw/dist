package broadcast_test

import (
	"testing"

	"dist/broadcast"
	"dist/node"
	"dist/sim"
)

func TestMajorAckBrValidityWithDropRate(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	c := sim.NewCluster(1)
	c.Net.DropRate = 0.3

	nodes := make(map[node.ID]*broadcast.MajorAckBr, len(peers))
	delivered := make(map[node.ID][]broadcast.URBDeliver, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		nodes[id] = broadcast.NewMajorAckBr(r)
		r.On(func(ev broadcast.URBDeliver) {
			delivered[id] = append(delivered[id], ev)
		})
		c.Add(r)
	}

	nodes["A"].Broadcast("hello")
	c.Send(nodes["A"].Flush()...)
	c.Run(40)

	if c.Net.Dropped == 0 {
		t.Fatalf("expected packet drops with DropRate=0.3")
	}
	for _, id := range peers {
		got := delivered[id]
		if len(got) != 1 || got[0].From != "A" || got[0].Payload != "hello" {
			t.Fatalf("node %s expected [hello from A], got %v", id, got)
		}
	}
}

func TestMajorAckBrUniformAgreementOnSenderCrash(t *testing.T) {
	peers := []node.ID{"A", "B", "C"} // majority = 2
	c := sim.NewCluster(2)

	nodes := make(map[node.ID]*broadcast.MajorAckBr, len(peers))
	delivered := make(map[node.ID][]broadcast.URBDeliver, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		nodes[id] = broadcast.NewMajorAckBr(r)
		r.On(func(ev broadcast.URBDeliver) {
			delivered[id] = append(delivered[id], ev)
		})
		c.Add(r)
	}

	// A can only reach B before crashing; B relays to C so majority {B, C} delivers.
	c.Net.BlockLink("A", "C")
	nodes["A"].Broadcast("partial")
	c.Send(nodes["A"].Flush()...)
	c.Run(2)
	c.Crash("A")
	c.Run(20)

	for _, id := range []node.ID{"B", "C"} {
		got := delivered[id]
		if len(got) != 1 || got[0].From != "A" || got[0].Payload != "partial" {
			t.Fatalf("node %s expected [partial from A], got %v", id, got)
		}
	}
}

func TestMajorAckBrWaitsForMajority(t *testing.T) {
	peers := []node.ID{"A", "B", "C"} // majority = 2
	c := sim.NewCluster(3)

	nodes := make(map[node.ID]*broadcast.MajorAckBr, len(peers))
	delivered := make(map[node.ID][]broadcast.URBDeliver, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		nodes[id] = broadcast.NewMajorAckBr(r)
		r.On(func(ev broadcast.URBDeliver) {
			delivered[id] = append(delivered[id], ev)
		})
		c.Add(r)
	}

	// Isolate A from both B and C: only A sees the message (1 <= 3/2).
	c.Partition([]node.ID{"A"}, []node.ID{"B", "C"})
	nodes["A"].Broadcast("wait")
	c.Send(nodes["A"].Flush()...)
	c.Run(20)

	// Even the sender A must NOT deliver without a majority of acks.
	for _, id := range peers {
		if len(delivered[id]) != 0 {
			t.Fatalf("node %s must not deliver without majority, got %v", id, delivered[id])
		}
	}

	// Heal partition: StubbornLink delivers A's pending broadcast to B and C, all 3 deliver.
	c.Heal()
	c.Run(30)
	for _, id := range peers {
		got := delivered[id]
		if len(got) != 1 || got[0].From != "A" || got[0].Payload != "wait" {
			t.Fatalf("node %s expected [wait from A] after heal, got %v", id, got)
		}
	}
}
