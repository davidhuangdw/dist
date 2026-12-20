package link_test

import (
	"testing"

	"dist/link"
)

func TestPerfectLinkDeduplicates(t *testing.T) {
	sender := link.NewPerfectLink("A")
	receiver := link.NewPerfectLink("B")

	out := sender.Send("B", "msg", "once")
	got, ok := receiver.Deliver(out[0])
	if !ok || got.Payload != "once" {
		t.Fatalf("expected first delivery once, got %+v ok=%v", got, ok)
	}
	if _, ok := receiver.Deliver(out[0]); ok {
		t.Fatalf("expected duplicate delivery to be dropped")
	}
}
