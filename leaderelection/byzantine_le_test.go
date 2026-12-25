package leaderelection

import (
	"slices"
	"testing"

	fd "dist/failuredetector"
	"dist/link"
	"dist/node"
	"dist/sim"
)

func TestByzantineLEComplaintQuorumAndSlanderResistance(t *testing.T) {
	peers := []node.ID{"A", "B", "C", "D"} // n=4, f=1, threshold f+1=2
	auth := link.NewAuthority()
	c := sim.NewCluster(1)

	leaders := make(map[node.ID]*ByzantineLE, len(peers))
	trusts := make(map[node.ID][]node.ID, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		r.On(func(ev Trust) {
			trusts[id] = append(trusts[id], ev.ID)
		})
		leaders[id] = NewByzantineLE(r, auth)
		c.Add(r)
	}

	c.Run(10)
	for _, id := range peers {
		if got := leaders[id].Leader(); got != "D" {
			t.Fatalf("node %s expected initial leader D, got %s", id, got)
		}
	}

	// Single complaint from A must NOT depose leader D.
	leaders["A"].Complain("D")
	c.Send(leaders["A"].Flush()...)
	c.Run(12)
	for _, id := range peers {
		if got := leaders[id].Leader(); got != "D" {
			t.Fatalf("single complaint must not depose D; node %s trusts %s", id, got)
		}
	}

	// Second distinct complaint from B reaches f+1=2; all nodes switch to non-default leader C.
	leaders["B"].Complain("D")
	c.Send(leaders["B"].Flush()...)
	c.Run(12)
	for _, id := range peers {
		if got := leaders[id].Leader(); got != "C" {
			t.Fatalf("node %s expected leader C after f+1 complaints, got %s", id, got)
		}
		if !slices.Equal(trusts[id], []node.ID{"D", "C"}) {
			t.Fatalf("node %s expected Trust sequence [D C], got %v", id, trusts[id])
		}
	}
}

func TestByzantineLEWithOptionalByzantineFD(t *testing.T) {
	peers := []node.ID{"A", "B", "C", "D"} // n=4, f=1
	auth := link.NewAuthority()
	c := sim.NewCluster(2)

	leaders := make(map[node.ID]*ByzantineLE, len(peers))
	fds := make(map[node.ID]*fd.ByzantineFD, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		le := NewByzantineLE(r, auth)
		fds[id] = fd.NewByzantineFD(r, auth)
		r.On(func(ev fd.Suspect) {
			le.Complain(ev.ID)
		})
		leaders[id] = le
		c.Add(r)
	}

	c.Run(6)

	// Upper layers on A and B report D (e.g., request timeout / selective muting).
	fds["A"].Complain("D")
	fds["B"].Complain("D")
	c.Send(fds["A"].Flush()...)
	c.Send(fds["B"].Flush()...)
	c.Run(24)

	for _, id := range []node.ID{"A", "B", "C"} {
		if got := leaders[id].Leader(); got != "C" {
			t.Fatalf("node %s expected leader C after f+1 FD accusations against D, got %s", id, got)
		}
	}
}
