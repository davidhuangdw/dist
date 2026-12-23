package failuredetector

import (
	"dist/link"
	"dist/node"
	"dist/utils"
)

type heartbeatReq struct{}
type heartbeatResp struct{}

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

// UsePerfectFD returns the shared PerfectFD on r.
func UsePerfectFD(r *node.Reactor, timeout int) *PerfectFD {
	return r.Use("fd.perfect", func() *PerfectFD {
		return NewPerfectFD(r, timeout)
	})
}

// IsSuspected reports whether id is currently suspected.
func (p *PerfectFD) IsSuspected(id node.ID) bool {
	return p.suspected[id]
}

func (p *PerfectFD) Alive() []node.ID {
	return utils.Exclude(p.Peers(), p.suspected)
}

func (p *PerfectFD) onTick(node.Tick) {
	p.tick++
	if p.tick < p.timeout {
		return
	}
	p.tick = 0
	p.onTimeout()
}
func (p *PerfectFD) onTimeout() {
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
		p.pl.Send(peer, heartbeatReq{})
	}
}

func (p *PerfectFD) onPLDeliver(ev link.PLDeliver) {
	switch ev.Payload.(type) {
	case heartbeatReq:
		p.pl.Send(ev.From, heartbeatResp{})
	case heartbeatResp:
		p.alive[ev.From] = true
	}
}

// func exclude(all []node.ID, excluded map[node.ID]bool) []node.ID {
// 	remain := make([]node.ID, 0, len(all)-len(excluded))
// 	for _, id := range all {
// 		if !excluded[id] {
// 			remain = append(remain, id)
// 		}
// 	}
// 	return remain

// }
