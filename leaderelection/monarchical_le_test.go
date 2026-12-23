package leaderelection_test

import (
	"slices"
	"testing"

	le "dist/leaderelection"
	"dist/node"
	"dist/sim"
)

func TestMonarchicalLEFailoverAndRestore(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	c := sim.NewCluster(1)

	leaders := make(map[node.ID]*le.MonarchicalLE, len(peers))
	trusts := make(map[node.ID][]node.ID, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		r.On(func(ev le.Trust) {
			trusts[id] = append(trusts[id], ev.ID)
		})
		leaders[id] = le.NewMonarchicalLE(r, 5)
		c.Add(r)
	}

	// All correct nodes initially trust highest-ranked peer C.
	c.Run(20)
	for _, id := range peers {
		if got := leaders[id].Leader(); got != "C" {
			t.Fatalf("node %s expected initial leader C, got %s", id, got)
		}
	}

	// Isolate C: A and B fail over to B, while isolated C trusts itself.
	c.Partition([]node.ID{"C"}, []node.ID{"A", "B"})
	c.Run(20)
	for _, id := range []node.ID{"A", "B"} {
		if got := leaders[id].Leader(); got != "B" {
			t.Fatalf("node %s expected leader B after C partitioned, got %s", id, got)
		}
	}
	if got := leaders["C"].Leader(); got != "C" {
		t.Fatalf("isolated C expected to trust itself, got %s", got)
	}

	// Heal partition: A and B restore C and remain stable with no extra Trust events.
	c.Heal()
	c.Run(40)
	for _, id := range peers {
		if got := leaders[id].Leader(); got != "C" {
			t.Fatalf("node %s expected leader C after heal, got %s", id, got)
		}
	}

	before := make(map[node.ID]int, len(peers))
	for _, id := range peers {
		before[id] = len(trusts[id])
	}
	c.Run(40)
	for _, id := range peers {
		if len(trusts[id]) != before[id] {
			t.Fatalf("node %s flapped after heal: %v", id, trusts[id])
		}
		assertNoConsecutiveDuplicates(t, id, trusts[id])
	}

	want := []node.ID{"C", "B", "C"}
	if !slices.Equal(trusts["A"], want) {
		t.Fatalf("expected Trust sequence %v on A, got %v", want, trusts["A"])
	}
	if !slices.Equal(trusts["C"], []node.ID{"C"}) {
		t.Fatalf("expected C to keep trusting [C], got %v", trusts["C"])
	}
}

func TestMonarchicalLESuppressesUnchangedLeader(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	c := sim.NewCluster(2)

	trusts := make(map[node.ID][]node.ID, len(peers))
	leaders := make(map[node.ID]*le.MonarchicalLE, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		r.On(func(ev le.Trust) {
			trusts[id] = append(trusts[id], ev.ID)
		})
		leaders[id] = le.NewMonarchicalLE(r, 5)
		c.Add(r)
	}

	// First crash C so all live nodes move off the default leader to B.
	c.Run(10)
	c.Crash("C")
	c.Run(30)
	if leaders["B"].Leader() != "B" {
		t.Fatalf("expected B to take over after C crashed, got %s", leaders["B"].Leader())
	}

	// Now crash lower-ranked peer A; B remains leader and emits no duplicate Trust.
	c.Crash("A")
	c.Run(30)

	if leaders["B"].Leader() != "B" {
		t.Fatalf("node B expected to remain on leader B, got %s", leaders["B"].Leader())
	}
	if !slices.Equal(trusts["B"], []node.ID{"C", "B"}) {
		t.Fatalf("node B expected Trust sequence [C B], got %v", trusts["B"])
	}
}
