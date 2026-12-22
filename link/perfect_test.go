package link_test

import (
	"testing"

	"dist/link"
	"dist/node"
)

func TestPerfectLinkDeduplicates(t *testing.T) {
	ra := node.NewReactor("A", []node.ID{"A", "B"})
	plA := link.NewPerfectLink(ra)

	rb := node.NewReactor("B", []node.ID{"A", "B"})
	link.NewPerfectLink(rb)

	var got []link.PLDeliver
	rb.On(func(ev link.PLDeliver) {
		got = append(got, ev)
	})

	plA.Send("B", "once")
	out := ra.Flush()
	rb.Step(out[0])
	rb.Step(out[0])

	if len(got) != 1 || got[0].From != "A" || got[0].Payload != "once" {
		t.Fatalf("expected single delivery [once], got %+v", got)
	}
}
