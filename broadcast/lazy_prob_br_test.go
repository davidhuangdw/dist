package broadcast

import (
	"slices"
	"testing"

	"dist/node"
	"dist/sim"
)

func TestLazyProbBrRepairsDroppedGapInOrder(t *testing.T) {
	peers := []node.ID{"A", "B", "C", "D"}
	c := sim.NewCluster(1)

	nodes := make(map[node.ID]*LazyProbBr, len(peers))
	delivered := make(map[node.ID][]string, len(peers))
	for i, id := range peers {
		r := node.NewReactor(id, peers)
		nodes[id] = NewLazyProbBr(r, 3, int64(30+i))
		r.On(func(ev LPBDeliver) {
			delivered[id] = append(delivered[id], ev.Payload.(string))
		})
		c.Add(r)
	}

	// Block gossip for m1 from reaching C, then heal before m2 is broadcast.
	// C receives m2 out of order, detects the gap (seq 1 missing), and lazily pulls m1.
	c.Partition([]node.ID{"C"}, []node.ID{"A", "B", "D"})
	nodes["A"].Broadcast("m1")
	c.Send(nodes["A"].Flush()...)
	c.Run(15)

	if len(delivered["C"]) != 0 {
		t.Fatalf("expected C to miss m1 while partitioned, got %v", delivered["C"])
	}

	c.Heal()
	nodes["A"].Broadcast("m2")
	c.Send(nodes["A"].Flush()...)
	c.Run(40)

	want := []string{"m1", "m2"}
	for _, id := range peers {
		if !slices.Equal(delivered[id], want) {
			t.Fatalf("node %s expected %v, got %v", id, want, delivered[id])
		}
	}
}

func TestLazyProbBrWithDropRate(t *testing.T) {
	peers := []node.ID{"A", "B", "C", "D"}
	c := sim.NewCluster(2)
	c.Net.DropRate = 0.2

	nodes := make(map[node.ID]*LazyProbBr, len(peers))
	delivered := make(map[node.ID][]string, len(peers))
	for i, id := range peers {
		r := node.NewReactor(id, peers)
		nodes[id] = NewLazyProbBr(r, 3, int64(40+i))
		r.On(func(ev LPBDeliver) {
			delivered[id] = append(delivered[id], ev.Payload.(string))
		})
		c.Add(r)
	}

	for _, msg := range []string{"m1", "m2", "m3"} {
		nodes["A"].Broadcast(msg)
		c.Send(nodes["A"].Flush()...)
		c.Run(10)
	}
	c.Run(60)

	if c.Net.Dropped == 0 {
		t.Fatalf("expected packet drops with DropRate=0.2")
	}
	want := []string{"m1", "m2", "m3"}
	for _, id := range peers {
		if !slices.Equal(delivered[id], want) {
			t.Fatalf("node %s expected %v, got %v", id, want, delivered[id])
		}
	}
}

func TestLazyProbBrSkipsUnrecoverableGapOnTimeout(t *testing.T) {
	peers := []node.ID{"A", "B", "C", "D"}
	c := sim.NewCluster(3)

	nodes := make(map[node.ID]*LazyProbBr, len(peers))
	delivered := make(map[node.ID][]string, len(peers))
	for i, id := range peers {
		r := node.NewReactor(id, peers)
		nodes[id] = NewLazyProbBr(r, 3, int64(50+i))
		r.On(func(ev LPBDeliver) {
			delivered[id] = append(delivered[id], ev.Payload.(string))
		})
		c.Add(r)
	}

	// Deliver seq=2 (and seq=3) to B while seq=1 exists nowhere in the cluster.
	c.Crash("A")
	nodes["B"].Emit(PBDeliver{From: "A", Payload: lpbMsg{sender: "A", seq: 2, payload: "m2"}})
	nodes["B"].Emit(PBDeliver{From: "A", Payload: lpbMsg{sender: "A", seq: 3, payload: "m3"}})
	c.Send(nodes["B"].Flush()...)

	// Before defaultGapTimeout expires, B is still waiting for m1.
	c.Run(defaultGapTimeout - 1)
	if len(delivered["B"]) != 0 {
		t.Fatalf("expected B to wait for missing m1 before timeout, got %v", delivered["B"])
	}

	// Once timeout expires, B skips m1 and delivers buffered [m2 m3] in order.
	c.Run(2)
	want := []string{"m2", "m3"}
	if !slices.Equal(delivered["B"], want) {
		t.Fatalf("expected B to skip m1 and deliver %v, got %v", want, delivered["B"])
	}
}
