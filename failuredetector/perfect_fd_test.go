package failuredetector_test

import (
	"testing"

	"dist/failuredetector"
	"dist/node"
	"dist/sim"
)

func TestPerfectFDSuspectsCrashedNode(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	c := sim.NewCluster(1)

	fds := make(map[node.ID]*failuredetector.PerfectFD, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		fds[id] = failuredetector.NewPerfectFD(r, 8)
		c.Add(r)
	}

	// Strong accuracy: no live node is suspected while all are up.
	c.Run(16)
	for _, id := range peers {
		for _, other := range peers {
			if fds[id].IsSuspected(other) {
				t.Fatalf("node %s wrongly suspected live node %s", id, other)
			}
		}
	}

	// Crash B and advance enough ticks for heartbeat timeout.
	c.Crash("B")
	c.Run(16)

	// Strong completeness: all correct nodes suspect B and nobody else.
	for _, id := range []node.ID{"A", "C"} {
		if !fds[id].IsSuspected("B") {
			t.Fatalf("node %s expected to suspect crashed node B", id)
		}
		for _, live := range []node.ID{"A", "C"} {
			if fds[id].IsSuspected(live) {
				t.Fatalf("node %s wrongly suspected live node %s", id, live)
			}
		}
	}
}

func TestPerfectFDWithReactor(t *testing.T) {
	peers := []node.ID{"A", "B"}
	c := sim.NewCluster(2)

	var suspectedByA []node.ID
	ra := node.NewReactor("A", peers)
	failuredetector.UsePerfectFD(ra, 5) // >= 2*MaxDelay+1
	ra.On(func(ev failuredetector.Suspect) {
		suspectedByA = append(suspectedByA, ev.ID)
	})
	c.Add(ra)

	rb := node.NewReactor("B", peers)
	failuredetector.UsePerfectFD(rb, 5)
	c.Add(rb)

	c.Crash("B")
	c.Run(16)

	if len(suspectedByA) != 1 || suspectedByA[0] != "B" {
		t.Fatalf("expected Reactor to receive [B], got %v", suspectedByA)
	}
}
