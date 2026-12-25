package failuredetector

import (
	"testing"

	"dist/link"
	"dist/node"
	"dist/sim"
)

func TestByzantineFDDetectsOnQuorumComplaints(t *testing.T) {
	peers := []node.ID{"A", "B", "C", "D"} // n=4, f=1, threshold f+1=2
	auth := link.NewAuthority()
	c := sim.NewCluster(1)

	fds := make(map[node.ID]*ByzantineFD, len(peers))
	suspected := make(map[node.ID][]node.ID, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		r.On(func(ev Suspect) {
			suspected[id] = append(suspected[id], ev.ID)
		})
		fds[id] = NewByzantineFD(r, auth)
		c.Add(r)
	}

	// Single accusation from A must NOT frame D.
	fds["A"].Complain("D")
	c.Send(fds["A"].Flush()...)
	c.Run(12)
	for _, id := range peers {
		if fds[id].IsSuspected("D") {
			t.Fatalf("node %s wrongly suspected D from a single accusation", id)
		}
	}

	// Second distinct accusation from B reaches f+1=2; all other nodes suspect D.
	fds["B"].Complain("D")
	c.Send(fds["B"].Flush()...)
	c.Run(12)
	for _, id := range []node.ID{"A", "B", "C"} {
		if !fds[id].IsSuspected("D") {
			t.Fatalf("node %s expected to suspect D after f+1 accusations", id)
		}
		if len(suspected[id]) != 1 || suspected[id][0] != "D" {
			t.Fatalf("node %s expected Suspect [D], got %v", id, suspected[id])
		}
	}
	if fds["D"].IsSuspected("D") {
		t.Fatalf("D must not suspect itself")
	}
}

func TestByzantineFDResistsSlander(t *testing.T) {
	peers := []node.ID{"A", "B", "C", "D"} // n=4, f=1, threshold f+1=2
	auth := link.NewAuthority()

	ra := node.NewReactor("A", peers)
	fda := NewByzantineFD(ra, auth)

	// Duplicate accusations from the same Byzantine node D still count as 1.
	ra.Emit(link.ALDeliver{From: "D", Payload: byzSuspect{Target: "B"}})
	ra.Emit(link.ALDeliver{From: "D", Payload: byzSuspect{Target: "B"}})
	ra.Flush()

	if fda.IsSuspected("B") {
		t.Fatalf("single Byzantine node must not frame honest node B")
	}

	// Second distinct accusation reaches f+1=2 and triggers suspicion.
	ra.Emit(link.ALDeliver{From: "C", Payload: byzSuspect{Target: "B"}})
	ra.Flush()

	if !fda.IsSuspected("B") {
		t.Fatalf("expected f+1 distinct accusations to trigger suspicion")
	}
}
