package broadcast_test

import (
	"testing"

	"dist/broadcast"
	"dist/node"
	"dist/sim"
)

func TestBEBValidity(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	c := sim.NewCluster(1)
	c.Net.DropRate = 0.5

	nodes := make(map[node.ID]*broadcast.BestEffortBr, len(peers))
	delivered := make(map[node.ID][]broadcast.BEBDeliver, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		nodes[id] = broadcast.NewBestEffortBr(r)
		r.On(func(ev broadcast.BEBDeliver) {
			delivered[id] = append(delivered[id], ev)
		})
		c.Add(r)
	}

	nodes["A"].Broadcast("hello")
	c.Send(nodes["A"].Flush()...)
	c.Run(30)

	if c.Net.Dropped == 0 {
		t.Fatalf("expected packet drops with DropRate=0.5")
	}

	// Validity: all correct peers deliver the message despite packet loss.
	for _, id := range peers {
		got := delivered[id]
		if len(got) != 1 || got[0].Payload != "hello" || got[0].From != "A" {
			t.Fatalf("node %s expected 1 message [hello from A], got %v", id, got)
		}
	}
}

func TestBEBPartitionHasNoAgreement(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	c := sim.NewCluster(2)
	c.Net.DropRate = 0.5

	nodes := make(map[node.ID]*broadcast.BestEffortBr, len(peers))
	delivered := make(map[node.ID][]broadcast.BEBDeliver, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		nodes[id] = broadcast.NewBestEffortBr(r)
		r.On(func(ev broadcast.BEBDeliver) {
			delivered[id] = append(delivered[id], ev)
		})
		c.Add(r)
	}

	// Isolate C from A before A broadcasts.
	c.Net.BlockLink("A", "C")
	nodes["A"].Broadcast("split")
	c.Send(nodes["A"].Flush()...)
	c.Run(30)

	if c.Net.Dropped == 0 {
		t.Fatalf("expected packet drops with DropRate=0.5")
	}
	if len(delivered["A"]) != 1 || len(delivered["B"]) != 1 {
		t.Fatalf("expected A and B to deliver, got A=%d B=%d",
			len(delivered["A"]), len(delivered["B"]))
	}
	if len(delivered["C"]) != 0 {
		t.Fatalf("expected C not to deliver due to blocked link, got %v", delivered["C"])
	}
}
