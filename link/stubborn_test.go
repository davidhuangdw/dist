package link_test

import (
	"testing"

	"dist/link"
	"dist/node"
)

func TestStubbornLinkRetransmitsUntilAcked(t *testing.T) {
	ra := node.NewReactor("A", []node.ID{"A", "B"})
	slA := link.NewStubbornLink(ra)

	rb := node.NewReactor("B", []node.ID{"A", "B"})
	link.NewStubbornLink(rb)

	var got []link.SLDeliver
	rb.On(func(ev link.SLDeliver) {
		got = append(got, ev)
	})

	slA.Send("B", "hi")
	out := ra.Flush()
	if len(out) != 1 {
		t.Fatalf("expected 1 send, got %d", len(out))
	}

	var retried int
	for range 6 {
		retried += len(ra.Tick())
	}
	if retried != 2 {
		t.Fatalf("expected 2 periodic retransmits in 6 ticks, got %d", retried)
	}

	// StubbornLink is crash-stop and does not retransmit on OnRecovery.
	if len(ra.OnRecovery()) != 0 {
		t.Fatalf("expected OnRecovery to return no messages")
	}

	// Receiver delivers and emits an ACK automatically.
	acks := rb.Step(out[0])
	if len(got) != 1 || got[0].From != "A" || got[0].Payload != "hi" {
		t.Fatalf("expected receiver to deliver hi, got %+v", got)
	}
	if len(acks) != 1 {
		t.Fatalf("expected 1 ack, got %+v", acks)
	}
	if _, ok := acks[0].Payload.(link.StubbornAck); !ok {
		t.Fatalf("expected StubbornAck payload, got %T", acks[0].Payload)
	}

	// Sender processes ACK and stops retransmitting.
	ra.Step(acks[0])
	for range 6 {
		if len(ra.Tick()) != 0 {
			t.Fatalf("expected no retransmits after ack")
		}
	}
}
