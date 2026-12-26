package broadcast

import (
	"slices"
	"testing"

	"dist/node"
	"dist/sim"
)

func TestWaitingCausalBrCrossNodeOrder(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	c := sim.NewCluster(1)

	nodes := make(map[node.ID]*WaitingCausalBr, len(peers))
	delivered := make(map[node.ID][]string, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		nodes[id] = NewWaitingCausalBr(r)
		r.On(func(ev CRBDeliver) {
			delivered[id] = append(delivered[id], ev.Payload.(string))
		})
		c.Add(r)
	}

	// Block m1 from reaching C directly, and block B -> C until B has delivered m1?
	// Force C to receive B's reply m2 before A's m1 by isolating C from A first.
	c.Net.BlockLink("A", "C")
	nodes["A"].Broadcast("m1")
	c.Send(nodes["A"].Flush()...)

	// Let B deliver m1 (A+B form a majority) while C is still behind on m1.
	c.Run(10)
	if !slices.Equal(delivered["B"], []string{"m1"}) {
		t.Fatalf("expected B to deliver [m1], got %v", delivered["B"])
	}

	// B replies with m2 (causally depends on m1); C must still deliver m1 before m2.
	nodes["B"].Broadcast("m2")
	c.Send(nodes["B"].Flush()...)
	c.Run(20)

	c.Heal()
	c.Run(20)

	want := []string{"m1", "m2"}
	for _, id := range peers {
		if !slices.Equal(delivered[id], want) {
			t.Fatalf("node %s expected causal order %v, got %v", id, want, delivered[id])
		}
	}
}

func TestWaitingCausalBrDeliversOutOfOrderBuffer(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	rc := node.NewReactor("C", peers)
	crbC := NewWaitingCausalBr(rc)

	var got []string
	rc.On(func(ev CRBDeliver) {
		got = append(got, ev.Payload.(string))
	})

	// Deliver m2 (depends on m1 from A) before m1 arrives.
	m2 := crbEnvelope{origin: "B", vc: map[node.ID]int{"A": 1, "B": 0}, payload: "m2"}
	m1 := crbEnvelope{origin: "A", vc: map[node.ID]int{"A": 0, "B": 0}, payload: "m1"}

	crbC.Emit(URBDeliver{From: "B", Payload: m2})
	crbC.Flush()
	if len(got) != 0 {
		t.Fatalf("expected m2 to wait for causal dependency m1, got %v", got)
	}

	// Once m1 arrives, both m1 and buffered m2 deliver in order.
	crbC.Emit(URBDeliver{From: "A", Payload: m1})
	crbC.Flush()
	want := []string{"m1", "m2"}
	if !slices.Equal(got, want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

func TestWaitingCausalBrSameSenderFIFO(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	c := sim.NewCluster(2)
	c.Net.MinDelay = 1
	c.Net.MaxDelay = 3
	c.Net.DropRate = 0.2

	nodes := make(map[node.ID]*WaitingCausalBr, len(peers))
	delivered := make(map[node.ID][]string, len(peers))
	for _, id := range peers {
		r := node.NewReactor(id, peers)
		nodes[id] = NewWaitingCausalBr(r)
		r.On(func(ev CRBDeliver) {
			delivered[id] = append(delivered[id], ev.Payload.(string))
		})
		c.Add(r)
	}

	// Burst m1, m2, m3 from A before any are URB-delivered; lsn guarantees FIFO order.
	nodes["A"].Broadcast("m1")
	nodes["A"].Broadcast("m2")
	nodes["A"].Broadcast("m3")
	c.Send(nodes["A"].Flush()...)
	c.Run(80)

	want := []string{"m1", "m2", "m3"}
	for _, id := range peers {
		if !slices.Equal(delivered[id], want) {
			t.Fatalf("node %s expected FIFO order %v, got %v", id, want, delivered[id])
		}
	}
}
