package link_test

import (
	"testing"

	"dist/link"
)

func TestLoggedPerfectLinkAcrossRecovery(t *testing.T) {
	sender := link.NewLoggedPerfectLink("A")
	receiver := link.NewLoggedPerfectLink("B")

	out := sender.Send("B", "msg", "durable")
	if got, ok := receiver.Deliver(out[0]); !ok || got.Payload != "durable" {
		t.Fatalf("expected first delivery, got %+v ok=%v", got, ok)
	}

	replayed := sender.OnRecovery()
	if len(replayed) != 1 {
		t.Fatalf("expected 1 replayed message on recovery, got %d", len(replayed))
	}
	if _, ok := receiver.Deliver(replayed[0]); ok {
		t.Fatalf("expected receiver to suppress duplicate after recovery")
	}
}
