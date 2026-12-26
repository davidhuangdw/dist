package broadcast

import (
	"maps"

	"dist/node"
	"dist/utils"
)

// CRBDeliver is emitted when WaitingCausalBr delivers a message in causal order.
type CRBDeliver struct {
	From    node.ID
	Payload any
}

type crbEnvelope struct {
	origin  node.ID
	vc      map[node.ID]int
	payload any
}

// WaitingCausalBr implements Waiting Causal Uniform Reliable Broadcast
// (CGR Algorithm 3.15) using vector clocks over MajorAckBr.
//
// Model: crash-stop (asynchronous, requires a majority of correct nodes).
// Uses: MajorAckBr (shared via node.Reactor).
//
// Properties:
//   - Inherits Validity, No duplication, No creation, and Uniform agreement from MajorAckBr.
//   - Causal order: if m1 causally precedes m2, no node delivers m2 before m1.
type WaitingCausalBr struct {
	*node.Reactor

	urb     *MajorAckBr
	vc      map[node.ID]int // delivered message count per origin
	lsn     int             // local broadcast sequence number
	pending []crbEnvelope   // URB-delivered messages waiting for causal deps
}

// NewWaitingCausalBr attaches a WaitingCausalBr to r.
func NewWaitingCausalBr(r *node.Reactor) *WaitingCausalBr {
	c := &WaitingCausalBr{
		Reactor: r,
		urb:     UseMajorAckBr(r),
		vc:      make(map[node.ID]int, len(r.Peers())),
	}
	r.On(c.onURBDeliver)
	return c
}

// UseWaitingCausalBr returns the shared WaitingCausalBr on r.
func UseWaitingCausalBr(r *node.Reactor) *WaitingCausalBr {
	return r.Use("broadcast.waiting_causal", func() *WaitingCausalBr {
		return NewWaitingCausalBr(r)
	})
}

// Broadcast attaches the current causal vector clock and broadcasts via MajorAckBr.
func (c *WaitingCausalBr) Broadcast(payload any) {
	w := maps.Clone(c.vc)
	w[c.ID()] = c.lsn
	c.lsn++
	c.urb.Broadcast(crbEnvelope{
		origin:  c.ID(),
		vc:      w,
		payload: payload,
	})
}

func (c *WaitingCausalBr) onURBDeliver(ev URBDeliver) {
	env, ok := ev.Payload.(crbEnvelope)
	if !ok {
		return
	}
	c.pending = append(c.pending, env)
	c.drainPending()
}

func (c *WaitingCausalBr) drainPending() {
	for {
		delivered := false
		for i := 0; i < len(c.pending); {
			env := c.pending[i]
			if !vcLessEq(env.vc, c.vc) {
				i++
				continue
			}
			// Remove matched entry and re-check remaining pending messages.
			c.pending = utils.SwapRemove(c.pending, i)

			c.vc[env.origin]++
			c.Emit(CRBDeliver{From: env.origin, Payload: env.payload})
			delivered = true
		}
		if !delivered {
			break
		}
	}
	if len(c.pending) == 0 {
		c.pending = nil
	}
}

func vcLessEq(a, b map[node.ID]int) bool {
	for id, v := range a {
		if v > b[id] {
			return false
		}
	}
	return true
}
