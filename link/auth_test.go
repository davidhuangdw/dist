package link

import (
	"testing"

	"dist/node"
	"dist/sim"
)

func TestAuthLinkDeliversWithDropRate(t *testing.T) {
	peers := []node.ID{"A", "B"}
	auth := NewAuthority()
	c := sim.NewCluster(1)
	c.Net.DropRate = 0.5

	ra := node.NewReactor("A", peers)
	alA := NewAuthLink(ra, auth)
	c.Add(ra)

	rb := node.NewReactor("B", peers)
	NewAuthLink(rb, auth)
	var got []ALDeliver
	rb.On(func(ev ALDeliver) {
		got = append(got, ev)
	})
	c.Add(rb)

	alA.Send("B", "hello")
	c.Send(ra.Flush()...)
	c.Run(30)

	if c.Net.Dropped == 0 {
		t.Fatalf("expected packet drops with DropRate=0.5")
	}
	if len(got) != 1 || got[0].From != "A" || got[0].Payload != "hello" {
		t.Fatalf("expected [hello from A], got %+v", got)
	}
}

func TestAuthLinkRejectsForgedMessages(t *testing.T) {
	peers := []node.ID{"A", "B", "C"}
	auth := NewAuthority()
	fakeAuth := NewAuthority()

	rb := node.NewReactor("B", peers)
	NewAuthLink(rb, auth)
	var gotB []ALDeliver
	rb.On(func(ev ALDeliver) {
		gotB = append(gotB, ev)
	})

	rc := node.NewReactor("C", peers)
	NewAuthLink(rc, auth)
	var gotC []ALDeliver
	rc.On(func(ev ALDeliver) {
		gotC = append(gotC, ev)
	})

	// 1. Spoofing: C signs as C, claims from=A.
	spoof := alEnvelope{
		from:    "A",
		payload: "pay me",
		sig:     auth.Signer("C").Sign("B", "pay me"),
	}
	rb.Emit(PLDeliver{From: "C", Payload: spoof})
	rb.Flush()

	// 2. Tampering: valid A->B signature with modified payload.
	validSig := auth.Signer("A").Sign("B", "100")
	tampered := alEnvelope{
		from:    "A",
		payload: "999",
		sig:     validSig,
	}
	rb.Emit(PLDeliver{From: "A", Payload: tampered})
	rb.Flush()

	// 3. Redirection: valid A->B envelope delivered to C.
	redirected := alEnvelope{
		from:    "A",
		payload: "100",
		sig:     validSig,
	}
	rc.Emit(PLDeliver{From: "A", Payload: redirected})
	rc.Flush()

	// 4. Wrong issuer: signed by untrusted Authority.
	wrongIssuer := alEnvelope{
		from:    "A",
		payload: "fake",
		sig:     fakeAuth.Signer("A").Sign("B", "fake"),
	}
	rb.Emit(PLDeliver{From: "A", Payload: wrongIssuer})
	rb.Flush()

	if len(gotB) != 0 {
		t.Fatalf("expected B to reject all forged messages, got %+v", gotB)
	}
	if len(gotC) != 0 {
		t.Fatalf("expected C to reject redirected message, got %+v", gotC)
	}
}
