package link

import (
	"reflect"
	"sync/atomic"

	"dist/node"
)

var nextAuthorityID atomic.Uint64

// Signature is an unforgeable token issued by Authority.
// Unexported fields prevent callers outside package link from forging or tampering.
type Signature struct {
	from    node.ID
	to      node.ID
	payload any
	issuer  *Authority
}

// Authority is an idealized signature oracle for verifying message authenticity.
type Authority struct {
	id uint64 // non-zero field prevents Go from aliasing distinct instances to zerobase
}

// NewAuthority creates a new trusted Authority.
func NewAuthority() *Authority {
	return &Authority{id: nextAuthorityID.Add(1)}
}

// Signer binds a node ID to an Authority so a node can only sign as itself.
type Signer struct {
	id   node.ID
	auth *Authority
}

// Signer returns a Signer bound to id.
func (a *Authority) Signer(id node.ID) Signer {
	return Signer{id: id, auth: a}
}

// Sign issues a Signature binding (s.id, to, payload) to this Authority.
func (s Signer) Sign(to node.ID, payload any) Signature {
	return Signature{
		from:    s.id,
		to:      to,
		payload: payload,
		issuer:  s.auth,
	}
}

// Verify checks that sig was issued by a for (from, to, payload).
func (a *Authority) Verify(from, to node.ID, payload any, sig Signature) bool {
	return sig.issuer == a &&
		sig.from == from &&
		sig.to == to &&
		reflect.DeepEqual(sig.payload, payload)
}
