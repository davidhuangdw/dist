package link_test

import (
	"testing"

	"dist/link"
)

func TestFairLossLink(t *testing.T) {
	fl := link.NewFairLossLink("A")
	out := fl.Send("B", "ping", "hello")
	if len(out) != 1 || out[0].From != "A" || out[0].To != "B" || out[0].Payload != "hello" {
		t.Fatalf("unexpected outbound: %+v", out)
	}
	got, ok := fl.Deliver(out[0])
	if !ok || got.Payload != "hello" {
		t.Fatalf("expected deliver hello, got %+v ok=%v", got, ok)
	}
	if fl.Tick() != nil || fl.OnRecovery() != nil {
		t.Fatalf("fair-loss link should not retransmit")
	}
}
