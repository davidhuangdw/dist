package link_test

import (
	"testing"

	"dist/link"
)

func TestStubbornLinkRetransmitsUntilAcked(t *testing.T) {
	sender := link.NewStubbornLink("A")
	receiver := link.NewStubbornLink("B")

	out := sender.Send("B", "ping", "hi")
	if len(out) != 1 {
		t.Fatalf("expected 1 send, got %d", len(out))
	}

	// Retransmits periodically on Tick while unacked.
	var retried int
	for range 6 {
		retried += len(sender.Tick())
	}
	if retried != 2 {
		t.Fatalf("expected 2 periodic retransmits in 6 ticks, got %d", retried)
	}

	// Retransmits on OnRecovery while unacked.
	if len(sender.OnRecovery()) != 1 {
		t.Fatalf("expected OnRecovery to retransmit 1 message")
	}

	// Receiver delivers and sends back an ACK.
	got, ok := receiver.Deliver(out[0])
	if !ok || got.Payload != "hi" {
		t.Fatalf("expected receiver to deliver hi, got %+v ok=%v", got, ok)
	}
	acks := receiver.Ack(out[0])
	if len(acks) != 1 {
		t.Fatalf("expected 1 ack, got %d", len(acks))
	}

	// Sender processes ACK and stops retransmitting.
	if _, delivered := sender.Deliver(acks[0]); delivered {
		t.Fatalf("ack should not be surfaced as an application delivery")
	}
	if len(sender.OnRecovery()) != 0 {
		t.Fatalf("expected no pending messages after ack")
	}
	for range 6 {
		if len(sender.Tick()) != 0 {
			t.Fatalf("expected no retransmits after ack")
		}
	}
}
