package node

import "reflect"

// Tick fires on each logical clock tick.
type Tick struct{}

// Recovery fires when a crashed node recovers.
type Recovery struct{}

// NetDeliver wraps an inbound network message from Step.
type NetDeliver struct {
	Msg Message
}

// NetSend wraps an outbound network message.
type NetSend struct {
	Msg Message
}

type typedEvent struct {
	typ reflect.Type
	val any
}

type handlerEntry struct {
	svc string
	fn  func(any)
}

// Reactor is a deterministic, single-node FIFO event dispatcher shared by modules on one node.
type Reactor struct {
	id        ID
	peers     []ID
	activeSvc string
	services  map[string]any
	refs      map[string]int
	svcEvents map[string][]reflect.Type
	handlers  map[reflect.Type][]handlerEntry
	queue     []typedEvent
	out       []Message
}

// NewReactor creates a Reactor for id with cluster peers.
func NewReactor(id ID, peers []ID) *Reactor {
	r := &Reactor{
		id:        id,
		peers:     peers,
		services:  make(map[string]any),
		refs:      make(map[string]int),
		svcEvents: make(map[string][]reflect.Type),
		handlers:  make(map[reflect.Type][]handlerEntry),
	}
	r.On(func(ev NetSend) {
		r.out = append(r.out, ev.Msg)
	})
	return r
}

func (r *Reactor) ID() ID {
	return r.id
}

// Peers returns the cluster peer list.
func (r *Reactor) Peers() []ID {
	return r.peers
}

// Use returns a ref-counted singleton under key, scoping On calls inside create to key.
func (r *Reactor) Use[T any](key string, create func() T) T {
	r.refs[key]++
	if v, ok := r.services[key]; ok {
		return v.(T)
	}
	prev := r.activeSvc
	r.activeSvc = key
	defer func() { r.activeSvc = prev }()

	v := create()
	r.services[key] = v
	return v
}

// Unuse decrements key's ref count and reclaims its service and handlers at zero.
func (r *Reactor) Unuse(key string) {
	if _, ok := r.refs[key]; !ok {
		return
	}
	if r.refs[key]--; r.refs[key] > 0 {
		return
	}
	delete(r.refs, key)
	delete(r.services, key)
	for _, typ := range r.svcEvents[key] {
		entries := r.handlers[typ]
		kept := entries[:0]
		for _, e := range entries {
			if e.svc != key {
				kept = append(kept, e)
			}
		}
		if len(kept) == 0 {
			delete(r.handlers, typ)
		} else {
			r.handlers[typ] = kept
		}
	}
	delete(r.svcEvents, key)
}

// On subscribes fn to events of type T.
func (r *Reactor) On[T any](fn func(ev T)) {
	typ := reflect.TypeFor[T]()
	svc := r.activeSvc
	r.handlers[typ] = append(r.handlers[typ], handlerEntry{
		svc: svc,
		fn: func(v any) {
			fn(v.(T))
		},
	})
	if svc != "" {
		r.svcEvents[svc] = append(r.svcEvents[svc], typ)
	}
}

// Emit enqueues an event of type T for FIFO dispatch.
func (r *Reactor) Emit[T any](ev T) {
	r.queue = append(r.queue, typedEvent{
		typ: reflect.TypeFor[T](),
		val: ev,
	})
}

// Flush drains queued events and returns outbound messages.
func (r *Reactor) Flush() []Message {
	return r.drain()
}

// Step emits NetDeliver for msg, drains events, and returns outbound messages.
func (r *Reactor) Step(msg Message) []Message {
	r.Emit(NetDeliver{Msg: msg})
	return r.drain()
}

// Tick emits Tick, drains events, and returns outbound messages.
func (r *Reactor) Tick() []Message {
	r.Emit(Tick{})
	return r.drain()
}

// OnRecovery emits Recovery, drains events, and returns outbound messages.
func (r *Reactor) OnRecovery() []Message {
	r.Emit(Recovery{})
	return r.drain()
}

func (r *Reactor) dispatch(typ reflect.Type, val any) {
	for _, e := range r.handlers[typ] {
		e.fn(val)
	}
}

func (r *Reactor) drain() []Message {
	for len(r.queue) > 0 {
		ev := r.queue[0]
		r.queue = r.queue[1:]
		r.dispatch(ev.typ, ev.val)
	}
	r.queue = nil // release old
	out := r.out
	r.out = nil
	return out
}
