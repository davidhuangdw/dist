package leaderelection

import (
	"slices"
	"testing"

	"dist/link"
	"dist/node"
	"dist/sim"
)

func TestRotatingByzantineLESlanderAndAmplification(t *testing.T) {
	peers := []node.ID{"A", "B", "C", "D"} // ring[round%4]: round 1=B -> 2=C -> 3=D -> 4=A
	auth := link.NewAuthority()
	c := sim.NewCluster(1)
	c.Net.DropRate = 0.2

	leaders := make(map[node.ID]*RotatingByzantineLE, len(peers))
	trusts := make(map[node.ID][]node.ID, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		r.On(func(ev Trust) {
			trusts[id] = append(trusts[id], ev.ID)
		})
		leaders[id] = NewRotatingByzantineLE(r, auth)
		c.Add(r)
	}

	// All nodes start in round 1 trusting B.
	c.Run(10)
	for _, id := range peers {
		if leaders[id].Round() != 1 || leaders[id].Leader() != "B" {
			t.Fatalf("node %s expected round 1 leader B, got round %d leader %s",
				id, leaders[id].Round(), leaders[id].Leader())
		}
	}

	// Complaining about a non-leader is ignored.
	leaders["D"].Complain("A")
	c.Send(leaders["D"].Flush()...)
	c.Run(20)
	for _, id := range peers {
		if leaders[id].Round() != 1 || leaders[id].Leader() != "B" {
			t.Fatalf("complaint for non-leader must be ignored; node %s at round %d", id, leaders[id].Round())
		}
	}

	// Single complaint for current leader B must NOT amplify or rotate.
	leaders["D"].Complain("B")
	c.Send(leaders["D"].Flush()...)
	c.Run(20)
	for _, id := range peers {
		if leaders[id].Round() != 1 || leaders[id].Leader() != "B" {
			t.Fatalf("single complaint must not rotate; node %s at round %d leader %s",
				id, leaders[id].Round(), leaders[id].Leader())
		}
	}

	// Second distinct complaint hits > f (2): honest nodes amplify, reach > 2f (3), and rotate to C.
	leaders["C"].Complain("B")
	c.Send(leaders["C"].Flush()...)
	c.Run(40)
	for _, id := range peers {
		if leaders[id].Round() != 2 || leaders[id].Leader() != "C" {
			t.Fatalf("node %s expected round 2 leader C, got round %d leader %s",
				id, leaders[id].Round(), leaders[id].Leader())
		}
		if !slices.Equal(trusts[id], []node.ID{"B", "C"}) {
			t.Fatalf("node %s expected Trust sequence [B C], got %v", id, trusts[id])
		}
	}
}

func TestRotatingByzantineLESlowNodeCatchesUpAndResistsFutureRoundDoS(t *testing.T) {
	peers := []node.ID{"A", "B", "C", "D"} // n=4, f=1
	auth := link.NewAuthority()
	c := sim.NewCluster(2)

	leaders := make(map[node.ID]*RotatingByzantineLE, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		leaders[id] = NewRotatingByzantineLE(r, auth)
		c.Add(r)
	}

	// Byzantine D sends an arbitrarily huge future round (DoS attempt) to C.
	leaders["C"].Emit(link.ALDeliver{From: "D", Payload: rbleComplaint{Round: 999999}})
	leaders["C"].Flush()
	if leaders["C"].Round() != 1 || leaders["C"].Leader() != "B" {
		t.Fatalf("single huge-round complaint must not advance C, got round %d", leaders["C"].Round())
	}
	if len(leaders["C"].highest) > len(peers) {
		t.Fatalf("highest map must stay O(N), got %d entries", len(leaders["C"].highest))
	}

	// Out-of-order round-2 complaints arrive at slow C while C is still in round 1.
	leaders["C"].Emit(link.ALDeliver{From: "A", Payload: rbleComplaint{Round: 2}})
	leaders["C"].Emit(link.ALDeliver{From: "B", Payload: rbleComplaint{Round: 2}})
	c.Send(leaders["C"].Flush()...)
	c.Run(30)

	// C jumps straight past round 1 and 2 to round 3 (leader D).
	if leaders["C"].Round() != 3 || leaders["C"].Leader() != "D" {
		t.Fatalf("expected C to catch up to round 3 leader D, got round %d leader %s",
			leaders["C"].Round(), leaders["C"].Leader())
	}

	// Stale round-1 complaint is safely ignored.
	leaders["C"].Emit(link.ALDeliver{From: "A", Payload: rbleComplaint{Round: 1}})
	leaders["C"].Flush()
	if leaders["C"].Round() != 3 || leaders["C"].Leader() != "D" {
		t.Fatalf("stale round-1 complaint must be ignored")
	}
}
