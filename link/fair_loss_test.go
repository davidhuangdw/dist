package link_test

import (
	"testing"

	"dist/link"
	"dist/node"
)

func TestFairLossLink(t *testing.T) {
	ra := node.NewReactor("A", []node.ID{"A", "B"})
	flA := link.NewFairLossLink(ra)

	rb := node.NewReactor("B", []node.ID{"A", "B"})
	link.NewFairLossLink(rb)

	var got []link.FLDeliver
	rb.On(func(ev link.FLDeliver) {
		got = append(got, ev)
	})

	flA.Send("B", "hello")
	out := ra.Flush()
	if len(out) != 1 || out[0].From != "A" || out[0].To != "B" || out[0].Payload != "hello" {
		t.Fatalf("unexpected outbound: %+v", out)
	}

	rb.Step(out[0])
	if len(got) != 1 || got[0].From != "A" || got[0].Payload != "hello" {
		t.Fatalf("expected deliver hello, got %+v", got)
	}
	if ra.Tick() != nil || ra.OnRecovery() != nil {
		t.Fatalf("fair-loss link should not retransmit")
	}
}
