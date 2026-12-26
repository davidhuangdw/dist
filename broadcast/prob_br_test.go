package broadcast_test

import (
	"testing"

	"dist/broadcast"
	"dist/node"
	"dist/sim"
)

func TestProbBrSpreadsAndDeduplicates(t *testing.T) {
	peers := []node.ID{"A", "B", "C", "D", "E"}
	c := sim.NewCluster(1)

	nodes := make(map[node.ID]*broadcast.ProbBr, len(peers))
	delivered := make(map[node.ID][]broadcast.PBDeliver, len(peers))
	for i, id := range peers {
		r := node.NewReactor(id, peers)
		nodes[id] = broadcast.NewProbBr(r, 3, int64(10+i))
		r.On(func(ev broadcast.PBDeliver) {
			delivered[id] = append(delivered[id], ev)
		})
		c.Add(r)
	}

	nodes["A"].Broadcast("rumor")
	c.Send(nodes["A"].Flush()...)
	c.Run(30)

	// Sender delivers immediately, gossip spreads to all peers at most once.
	for _, id := range peers {
		got := delivered[id]
		if len(got) != 1 || got[0].From != "A" || got[0].Payload != "rumor" {
			t.Fatalf("node %s expected [rumor from A], got %v", id, got)
		}
	}
}

func TestProbBrMayMissUnderLoss(t *testing.T) {
	peers := []node.ID{"A", "B", "C", "D"}
	c := sim.NewCluster(2)
	c.Net.DropRate = 0.8

	nodes := make(map[node.ID]*broadcast.ProbBr, len(peers))
	delivered := make(map[node.ID][]broadcast.PBDeliver, len(peers))
	for i, id := range peers {
		r := node.NewReactor(id, peers)
		nodes[id] = broadcast.NewProbBr(r, 1, int64(20+i))
		r.On(func(ev broadcast.PBDeliver) {
			delivered[id] = append(delivered[id], ev)
		})
		c.Add(r)
	}

	nodes["A"].Broadcast("fragile")
	c.Send(nodes["A"].Flush()...)
	c.Run(30)

	// Because ProbBr uses FairLossLink without retransmission/pull, high loss can cause misses.
	if len(delivered["A"]) != 1 {
		t.Fatalf("expected sender A to deliver locally, got %v", delivered["A"])
	}
	if c.Net.Dropped == 0 {
		t.Fatalf("expected packet drops with DropRate=0.8")
	}
	reached := 0
	for _, id := range peers {
		if len(delivered[id]) == 1 {
			reached++
		}
	}
	if reached == len(peers) {
		t.Fatalf("expected some peer to miss under 80%% loss with fanout=1")
	}
}
