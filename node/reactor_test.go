package node_test

import (
	"slices"
	"testing"

	"dist/node"
)

type testSuspect struct{ ID node.ID }
type testTrust struct{ Leader node.ID }

func TestReactorDeterministicFIFO(t *testing.T) {
	r := node.NewReactor("A", []node.ID{"A", "B", "C"})
	var order []string

	r.On(func(node.Tick) {
		order = append(order, "fd.tick")
		r.Emit(testSuspect{ID: "B"})
	})

	r.On(func(ev testSuspect) {
		order = append(order, "le.suspect:"+string(ev.ID))
		r.Emit(testTrust{Leader: "C"})
	})

	r.On(func(ev testSuspect) {
		order = append(order, "urb.suspect:"+string(ev.ID))
		r.Emit(node.NetSend{Msg: node.Message{From: "A", To: "C", Payload: "retransmit"}})
	})

	r.On(func(ev testTrust) {
		order = append(order, "consensus.trust:"+string(ev.Leader))
		r.Emit(node.NetSend{Msg: node.Message{From: "A", To: "C", Payload: "prepare"}})
	})

	out := r.Tick()

	wantOrder := []string{"fd.tick", "le.suspect:B", "urb.suspect:B", "consensus.trust:C"}
	if !slices.Equal(order, wantOrder) {
		t.Fatalf("expected order %v, got %v", wantOrder, order)
	}
	if len(out) != 2 || out[0].Payload != "retransmit" || out[1].Payload != "prepare" {
		t.Fatalf("unexpected outbound messages: %+v", out)
	}
}

func TestReactorUseSharesSingletonAndUnuseReclaims(t *testing.T) {
	r := node.NewReactor("A", []node.ID{"A", "B"})
	calls := 0
	var seen []string

	create := func() *int {
		calls++
		v := calls
		r.On(func(ev testSuspect) {
			seen = append(seen, "ev:"+string(ev.ID))
		})
		r.On(func(node.Tick) {
			seen = append(seen, "tick")
		})
		r.On(func(node.Recovery) {
			seen = append(seen, "recovery")
		})
		return &v
	}

	a := r.Use("ec:1", create)
	b := r.Use("ec:1", create)
	if calls != 1 || a != b || *a != 1 {
		t.Fatalf("expected singleton created once, calls=%d a=%v b=%v", calls, a, b)
	}

	// First Unuse decrements ref count from 2 to 1; handlers remain active.
	r.Unuse("ec:1")
	r.Emit(testSuspect{ID: "B"})
	r.Tick()
	r.OnRecovery()
	if len(seen) != 3 {
		t.Fatalf("expected 3 events while ref count > 0, got %v", seen)
	}

	// Second Unuse decrements ref count to 0 and reclaims handlers.
	r.Unuse("ec:1")
	seen = nil
	r.Emit(testSuspect{ID: "B"})
	r.Tick()
	r.OnRecovery()
	if len(seen) != 0 {
		t.Fatalf("expected no handlers invoked after final Unuse, got %v", seen)
	}

	// Unknown/extra Unuse is a safe no-op.
	r.Unuse("ec:1")

	c := r.Use("ec:1", create)
	if calls != 2 || *c != 2 {
		t.Fatalf("expected fresh instance after Unuse, calls=%d val=%d", calls, *c)
	}
}

func TestReactorNestedUseScopes(t *testing.T) {
	r := node.NewReactor("A", []node.ID{"A", "B"})
	var log []string

	r.Use("outer", func() struct{} {
		r.Use("inner", func() struct{} {
			r.On(func(ev testSuspect) {
				log = append(log, "inner")
			})
			return struct{}{}
		})
		r.On(func(ev testSuspect) {
			log = append(log, "outer")
		})
		return struct{}{}
	})

	r.Unuse("outer")
	r.Emit(testSuspect{ID: "B"})
	r.Tick()

	if !slices.Equal(log, []string{"inner"}) {
		t.Fatalf("expected only inner handler to remain, got %v", log)
	}
}
