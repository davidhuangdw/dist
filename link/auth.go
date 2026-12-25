package link

import "dist/node"

// ALDeliver is emitted when AuthLink delivers an authenticated message.
type ALDeliver struct {
	From    node.ID
	Payload any
}

type alEnvelope struct {
	from    node.ID
	payload any
	sig     Signature
}

// AuthLink implements an authenticated perfect point-to-point link (al)
// over a shared PerfectLink using an idealized Authority.
//
// Model: crash-stop (authenticity against spoofing, tampering, and redirection).
// Uses: PerfectLink (shared via node.Reactor).
//
// Properties:
//   - Reliable delivery: if a correct node sends m to a correct destination, m is eventually delivered.
//   - No duplication: no message is delivered more than once.
//   - Authenticity: if a correct node delivers (p, m) and p is correct, p previously sent m to it.
type AuthLink struct {
	*node.Reactor

	pl     *PerfectLink
	auth   *Authority
	signer Signer
}

// NewAuthLink attaches an AuthLink to r using the shared trusted Authority.
func NewAuthLink(r *node.Reactor, auth *Authority) *AuthLink {
	al := &AuthLink{
		Reactor: r,
		pl:      UsePerfect(r),
		auth:    auth,
		signer:  auth.Signer(r.ID()),
	}
	r.On(al.onPLDeliver)
	return al
}

// UseAuth returns the shared AuthLink on r.
func UseAuth(r *node.Reactor, auth *Authority) *AuthLink {
	return r.Use("link.auth", func() *AuthLink {
		return NewAuthLink(r, auth)
	})
}

// Send signs (self, to, payload) and transmits it over the shared PerfectLink.
func (a *AuthLink) Send(to node.ID, payload any) {
	sig := a.signer.Sign(to, payload)
	a.pl.Send(to, alEnvelope{
		from:    a.ID(),
		payload: payload,
		sig:     sig,
	})
}

func (a *AuthLink) onPLDeliver(ev PLDeliver) {
	env, ok := ev.Payload.(alEnvelope)
	if !ok {
		return
	}
	if !a.auth.Verify(env.from, a.ID(), env.payload, env.sig) {
		return
	}
	a.Emit(ALDeliver{From: env.from, Payload: env.payload})
}
