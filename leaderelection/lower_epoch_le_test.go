package leaderelection_test

import (
	"slices"
	"testing"

	le "dist/leaderelection"
	"dist/node"
	"dist/sim"
)

func assertNoConsecutiveDuplicates(t *testing.T, id node.ID, seq []node.ID) {
	t.Helper()
	for i := 1; i < len(seq); i++ {
		if seq[i] == seq[i-1] {
			t.Fatalf("node %s emitted duplicate consecutive Trust %s in %v", id, seq[i], seq)
		}
	}
}

func assertAllTrust(t *testing.T, leaders map[node.ID]*le.LowerEpochLE, ids []node.ID, want node.ID) {
	t.Helper()
	for _, id := range ids {
		if got := leaders[id].Leader(); got != want {
			t.Fatalf("node %s expected leader %s, got %s", id, want, got)
		}
	}
}

func TestLowerEpochLEPrefersLowestEpoch(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	c := sim.NewCluster(1)

	leaders := make(map[node.ID]*le.LowerEpochLE, len(peers))
	trusts := make(map[node.ID][]node.ID, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		r.On(func(ev le.Trust) {
			trusts[id] = append(trusts[id], ev.ID)
		})
		leaders[id] = le.NewLowerEpochLE(r)
		c.Add(r)
	}

	// All nodes start in epoch 1; tie breaks to highest ID C.
	c.Run(30)
	assertAllTrust(t, leaders, peers, "C")

	// Crash and recover C (epoch 2): all nodes switch to lower-epoch B.
	c.Crash("C")
	c.Run(20)
	c.Recover("C")
	c.Run(40)
	assertAllTrust(t, leaders, peers, "B")

	// Crash and recover B (epoch 2): A is the sole epoch-1 node and wins.
	c.Crash("B")
	c.Run(20)
	c.Recover("B")
	c.Run(60)
	assertAllTrust(t, leaders, peers, "A")

	// A never restarted so it must never emit consecutive duplicate Trust events.
	assertNoConsecutiveDuplicates(t, "A", trusts["A"])
	if !slices.Equal(trusts["A"], []node.ID{"C", "B", "A"}) {
		t.Fatalf("expected Trust sequence [C B A] on A, got %v", trusts["A"])
	}
	// C re-emits initial Trust C upon recovery, then converges to B and A.
	if !slices.Equal(trusts["C"], []node.ID{"C", "C", "B", "A"}) {
		t.Fatalf("expected Trust sequence [C C B A] on C, got %v", trusts["C"])
	}
	// B resets to initial leader C upon recovery, then converges to A.
	if !slices.Equal(trusts["B"], []node.ID{"C", "B", "C", "A"}) {
		t.Fatalf("expected Trust sequence [C B C A] on B, got %v", trusts["B"])
	}
}

func TestLowerEpochLERecoversAfterPartition(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	c := sim.NewCluster(2)

	leaders := make(map[node.ID]*le.LowerEpochLE, len(peers))
	trusts := make(map[node.ID][]node.ID, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		r.On(func(ev le.Trust) {
			trusts[id] = append(trusts[id], ev.ID)
		})
		leaders[id] = le.NewLowerEpochLE(r)
		c.Add(r)
	}

	c.Run(20)
	assertAllTrust(t, leaders, peers, "C")

	// Isolate C: A and B elect B, while isolated C trusts itself.
	c.Partition([]node.ID{"C"}, []node.ID{"A", "B"})
	c.Run(30)
	assertAllTrust(t, leaders, []node.ID{"A", "B"}, "B")
	assertAllTrust(t, leaders, []node.ID{"C"}, "C")

	// Heal partition: all nodes converge back to C and stay stable.
	c.Heal()
	c.Run(60)
	assertAllTrust(t, leaders, peers, "C")

	before := make(map[node.ID]int, len(peers))
	for _, id := range peers {
		before[id] = len(trusts[id])
	}
	c.Run(40)
	for _, id := range peers {
		assertAllTrust(t, leaders, peers, "C")
		if len(trusts[id]) != before[id] {
			t.Fatalf("node %s flapped after convergence: %v", id, trusts[id])
		}
		assertNoConsecutiveDuplicates(t, id, trusts[id])
	}
}

func TestLowerEpochLEWithDropRate(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}

	for seed := int64(1); seed <= 10; seed++ {
		c := sim.NewCluster(seed)
		c.Net.MinDelay = 1
		c.Net.MaxDelay = 3
		c.Net.DropRate = 0.2

		leaders := make(map[node.ID]*le.LowerEpochLE, len(peers))
		trusts := make(map[node.ID][]node.ID, len(peers))
		for _, id := range peers {
			r := node.NewReactor(id, peers)
			r.On(func(ev le.Trust) {
				trusts[id] = append(trusts[id], ev.ID)
			})
			leaders[id] = le.NewLowerEpochLE(r)
			c.Add(r)
		}

		// Phase 1: lossy, high-latency network before GST; crash & recover C so
		// the target leader becomes non-default B (epoch 1) instead of C (epoch 2).
		c.Run(40)
		c.Crash("C")
		c.Run(20)
		c.Recover("C")
		c.Run(60)
		if c.Net.Dropped == 0 {
			t.Fatalf("seed %d: expected packet drops with DropRate=0.2", seed)
		}

		// Phase 2: enter GST (DropRate=0); all nodes must converge on B and stop flapping.
		c.Net.DropRate = 0
		c.Run(80)
		assertAllTrust(t, leaders, peers, "B")

		before := make(map[node.ID]int, len(peers))
		for _, id := range peers {
			before[id] = len(trusts[id])
		}
		c.Run(60)
		for _, id := range peers {
			if got := leaders[id].Leader(); got != "B" {
				t.Fatalf("seed %d: node %s left B during stability window, got %s", seed, id, got)
			}
			if len(trusts[id]) != before[id] {
				t.Fatalf("seed %d: node %s emitted extra Trust after GST: %v", seed, id, trusts[id])
			}
			if id != "C" {
				assertNoConsecutiveDuplicates(t, id, trusts[id])
			}
		}
	}
}
