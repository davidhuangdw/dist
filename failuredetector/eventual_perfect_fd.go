package failuredetector

import (
	"dist/link"
	"dist/node"
	"dist/utils"
)

// Restore is emitted when a previously suspected peer is alive again.
type Restore struct {
	ID node.ID
}

// EventualPerfectFD implements an eventually perfect failure detector (◇P).
//
// Model: crash-stop (partially synchronous system).
// Uses: PerfectLink (shared via node.Reactor).
//
// Properties:
//   - Strong completeness: eventually every crashed node is permanently suspected by every correct node.
//   - Eventually strong accuracy: there is a time after which no correct node is suspected.
//
// idea: increase timeout and Restore if heartbeatResp delayed
type EventualPerfectFD struct {
	*node.Reactor

	pl        *link.PerfectLink
	timeout   int
	delta     int
	tick      int
	alive     map[node.ID]bool
	suspected map[node.ID]bool
}

// NewEventualPerfectFD attaches an EventualPerfectFD to r.
func NewEventualPerfectFD(r *node.Reactor, timeout int) *EventualPerfectFD {
	if timeout <= 0 {
		timeout = 4
	}
	alive := make(map[node.ID]bool, len(r.Peers()))
	for _, p := range r.Peers() {
		alive[p] = true
	}
	fd := &EventualPerfectFD{
		Reactor:   r,
		pl:        link.UsePerfect(r),
		timeout:   timeout,
		delta:     timeout,
		alive:     alive,
		suspected: make(map[node.ID]bool),
	}
	r.On(fd.onPLDeliver)
	r.On(fd.onTick)
	return fd
}

// UseEventualPerfectFD returns the shared EventualPerfectFD on r.
func UseEventualPerfectFD(r *node.Reactor, timeout int) *EventualPerfectFD {
	return r.Use("fd.eventual_perfect", func() *EventualPerfectFD {
		return NewEventualPerfectFD(r, timeout)
	})
}

// IsSuspected reports whether id is currently suspected.
func (p *EventualPerfectFD) IsSuspected(id node.ID) bool {
	return p.suspected[id]
}

func (p *EventualPerfectFD) Alive() []node.ID {
	return utils.Exclude(p.Peers(), p.suspected)
}

func (p *EventualPerfectFD) onTick(node.Tick) {
	p.tick++
	if p.tick < p.timeout {
		return
	}
	p.tick = 0
	p.onTimeout()
}

func (p *EventualPerfectFD) onTimeout() {
	self := p.ID()
	for _, peer := range p.Peers() {
		if peer == self {
			continue
		}
		if p.alive[peer] {
			if p.suspected[peer] {
				p.suspected[peer] = false
				p.Emit(Restore{ID: peer})
				p.timeout += p.delta // wrong due to short-timeout
			}
		} else if !p.suspected[peer] {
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

func (p *EventualPerfectFD) onPLDeliver(ev link.PLDeliver) {
	switch ev.Payload.(type) {
	case heartbeatReq:
		p.pl.Send(ev.From, heartbeatResp{})
	case heartbeatResp:
		p.alive[ev.From] = true
	}
}
