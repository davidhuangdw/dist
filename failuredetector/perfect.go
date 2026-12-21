package failuredetector

import (
	"dist/link"
	"dist/node"
)

const (
	// MsgHeartbeatReq requests a heartbeat reply from a peer.
	MsgHeartbeatReq = "pfd_hb_req"
	// MsgHeartbeatResp replies to a heartbeat request.
	MsgHeartbeatResp = "pfd_hb_resp"
)

// Suspect is emitted when a peer is newly suspected.
type Suspect struct {
	ID node.ID
}

// PerfectFD implements a perfect failure detector (P) using periodic heartbeats.
//
// Model: crash-stop (synchronous system).
// Uses: PerfectLink (shared via node.Reactor).
//
// Properties:
//   - Strong completeness: eventually every crashed node is permanently suspected by every correct node.
//   - Strong accuracy: no node is suspected before it crashes.
type PerfectFD struct {
	*node.Reactor

	pl        *link.PerfectLink
	timeout   int
	tick      int
	alive     map[node.ID]bool
	suspected map[node.ID]bool
}

// NewPerfectFD attaches a PerfectFD to r.
func NewPerfectFD(r *node.Reactor, timeout int) *PerfectFD {
	if timeout <= 0 {
		timeout = 4
	}
	alive := make(map[node.ID]bool, len(r.Peers()))
	for _, p := range r.Peers() {
		alive[p] = true
	}
	fd := &PerfectFD{
		Reactor:   r,
		pl:        link.UsePerfect(r),
		timeout:   timeout,
		alive:     alive,
		suspected: make(map[node.ID]bool),
	}
	r.On(fd.onPLDeliver)
	r.On(fd.onTick)
	return fd
}

// UsePerfect returns the shared PerfectFD on r.
func UsePerfect(r *node.Reactor, timeout int) *PerfectFD {
	return r.Use("fd.perfect", func() *PerfectFD {
		return NewPerfectFD(r, timeout)
	})
}

// IsSuspected reports whether id is currently suspected.
func (p *PerfectFD) IsSuspected(id node.ID) bool {
	return p.suspected[id]
}

func (p *PerfectFD) onTick(node.Tick) {
	p.tick++
	if p.tick%p.timeout != 0 {
		return
	}

	self := p.ID()
	for _, peer := range p.Peers() {
		if peer == self {
			continue
		}
		if !p.alive[peer] && !p.suspected[peer] {
			p.suspected[peer] = true
			p.Emit(Suspect{ID: peer})
		}
	}

	clear(p.alive)
	p.alive[self] = true

	for _, peer := range p.Peers() {
		if peer == self {
			continue
		}
		p.pl.Send(peer, MsgHeartbeatReq, nil)
	}
}

func (p *PerfectFD) onPLDeliver(ev link.PLDeliver) {
	msg := ev.Msg
	switch msg.Type {
	case MsgHeartbeatReq:
		p.pl.Send(msg.From, MsgHeartbeatResp, nil)
	case MsgHeartbeatResp:
		p.alive[msg.From] = true
	}
}
