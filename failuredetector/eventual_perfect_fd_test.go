package failuredetector_test

import (
	"testing"

	"dist/failuredetector"
	"dist/node"
	"dist/sim"
)

func TestEventualPerfectFDCompleteness(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	c := sim.NewCluster(1)

	fds := make(map[node.ID]*failuredetector.EventualPerfectFD, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		fds[id] = failuredetector.NewEventualPerfectFD(r, 5)
		c.Add(r)
	}

	c.Run(20)
	c.Crash("B")
	c.Run(30)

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

func TestEventualPerfectFDRestoreAfterPartition(t *testing.T) {
	peers := []node.ID{"A", "B"}
	c := sim.NewCluster(2)

	var events []string
	ra := node.NewReactor("A", peers)
	fda := failuredetector.UseEventualPerfectFD(ra, 5)
	ra.On(func(ev failuredetector.Suspect) {
		events = append(events, "suspect:"+string(ev.ID))
	})
	ra.On(func(ev failuredetector.Restore) {
		events = append(events, "restore:"+string(ev.ID))
	})
	c.Add(ra)

	rb := node.NewReactor("B", peers)
	failuredetector.UseEventualPerfectFD(rb, 5)
	c.Add(rb)

	// Partition triggers suspicion.
	c.Partition([]node.ID{"A"}, []node.ID{"B"})
	c.Run(20)
	if !fda.IsSuspected("B") {
		t.Fatalf("expected A to suspect B during partition")
	}

	// Healing triggers restore.
	c.Heal()
	c.Run(30)
	if fda.IsSuspected("B") {
		t.Fatalf("expected A to restore B after heal")
	}
	if len(events) < 2 || events[0] != "suspect:B" || events[len(events)-1] != "restore:B" {
		t.Fatalf("unexpected events: %v", events)
	}
}

func TestEventualPerfectFDAdaptsToHighLatency(t *testing.T) {
	peers := []node.ID{"A", "B"}
	c := sim.NewCluster(3)
	c.Net.MinDelay = 1
	c.Net.MaxDelay = 3 // RTT up to 6 ticks

	var suspects, restores int
	ra := node.NewReactor("A", peers)
	fda := failuredetector.NewEventualPerfectFD(ra, 1) // intentionally too short
	ra.On(func(ev failuredetector.Suspect) {
		if ev.ID == "B" {
			suspects++
		}
	})
	ra.On(func(ev failuredetector.Restore) {
		if ev.ID == "B" {
			restores++
		}
	})
	c.Add(ra)

	rb := node.NewReactor("B", peers)
	failuredetector.NewEventualPerfectFD(rb, 1)
	c.Add(rb)

	// Initial rounds falsely suspect then adapt timeout upward.
	c.Run(100)
	if suspects == 0 || restores == 0 {
		t.Fatalf("expected initial false suspicion and restore, suspects=%d restores=%d", suspects, restores)
	}

	// After timeout adapts, no further false suspicions occur (eventually strong accuracy).
	prevSuspects := suspects
	c.Run(100)
	if fda.IsSuspected("B") {
		t.Fatalf("expected B not to be suspected after adaptation")
	}
	if suspects != prevSuspects {
		t.Fatalf("expected no new false suspicions after adaptation, before=%d after=%d", prevSuspects, suspects)
	}
}
