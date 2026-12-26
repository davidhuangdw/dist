package broadcast

import (
	"strconv"

	"dist/node"
)

// URBDeliver is emitted when MajorAckBr delivers a message.
type URBDeliver struct {
	From    node.ID
	Payload any
}

type urbEnvelope struct {
	id      string
	origin  node.ID
	payload any
}

// MajorAckBr implements Majority-Ack Uniform Reliable Broadcast (CGR Algorithm 3.5).
//
// Model: crash-stop (asynchronous, requires a majority of correct nodes: f < N/2).
// Uses: BestEffortBr (shared via node.Reactor). No failure detector needed.
//
// Properties:
//   - Validity: if a correct node broadcasts m, it eventually delivers m.
//   - No duplication: no message is delivered more than once.
//   - No creation: every delivered message was previously broadcast.
//   - Uniform agreement: if any node (correct or faulty) delivers m, every correct node delivers m.
type MajorAckBr struct {
	*node.Reactor

	beb  *BestEffortBr
	seq  int
	acks map[string]map[node.ID]bool // absent=unseen, non-nil=pending, nil=delivered
}

// NewMajorAckBr attaches a MajorAckBr to r.
func NewMajorAckBr(r *node.Reactor) *MajorAckBr {
	u := &MajorAckBr{
		Reactor: r,
		beb:     UseBestEffortBr(r),
		acks:    make(map[string]map[node.ID]bool),
	}
	r.On(u.onBEBDeliver)
	return u
}

// UseMajorAckBr returns the shared MajorAckBr on r.
func UseMajorAckBr(r *node.Reactor) *MajorAckBr {
	return r.Use("broadcast.major_ack", func() *MajorAckBr {
		return NewMajorAckBr(r)
	})
}

// Broadcast relays payload through BestEffortBr until a majority acknowledges it.
func (u *MajorAckBr) Broadcast(payload any) {
	u.seq++
	env := urbEnvelope{
		id:      string(u.ID()) + "-" + strconv.Itoa(u.seq),
		origin:  u.ID(),
		payload: payload,
	}
	u.acks[env.id] = map[node.ID]bool{u.ID(): true}
	u.beb.Broadcast(env)
}

func (u *MajorAckBr) onBEBDeliver(ev BEBDeliver) {
	env, ok := ev.Payload.(urbEnvelope)
	if !ok {
		return
	}
	set, seen := u.acks[env.id]
	if seen && set == nil {
		return // already delivered
	}
	if !seen {
		set = make(map[node.ID]bool)
		u.acks[env.id] = set
		u.beb.Broadcast(env)
	}
	set[ev.From] = true
	if len(set) > len(u.Peers())/2 {
		u.acks[env.id] = nil // mark delivered and release inner map for GC
		u.Emit(URBDeliver{From: env.origin, Payload: env.payload})
	}
}
