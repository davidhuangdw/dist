package broadcast

import (
	"dist/link"
	"dist/node"
)

const defaultGapTimeout = 20

// LPBDeliver is emitted when LazyProbBr delivers a message in per-sender FIFO order.
type LPBDeliver struct {
	From    node.ID
	Payload any
}

type lpbMsg struct {
	sender  node.ID
	seq     int
	payload any
}

type lpbReq struct {
	sender node.ID
	seq    int
}

// LazyProbBr implements Lazy Probabilistic Broadcast (CGR Algorithm 3.17):
// eager gossip via ProbBr plus pull-based gap repair over PerfectLink.
//
// Model: crash-stop (unreliable gossip + reliable pull repair).
// Uses: ProbBr (gossip) and PerfectLink (pull repair), shared via node.Reactor.
//
// Properties:
//   - No duplication, no creation, per-sender FIFO order.
//   - Lazy repair: when a sequence gap (seq > next[sender]) is detected, missing
//     messages are pulled from the relaying peer and sender over PerfectLink.
//   - Gap timeout: if a missing sequence is still absent after gapTimeout ticks,
//     it is skipped so later buffered messages are not blocked forever.
type LazyProbBr struct {
	*node.Reactor

	pb         *ProbBr
	pl         *link.PerfectLink
	seq        int
	gapTimeout int
	next       map[node.ID]int            // next expected seq per sender (1-indexed)
	stored     map[node.ID]map[int]lpbMsg // buffers out-of-order msgs and serves pull requests
	gapTicks   map[node.ID]int            // ticks spent waiting on each sender's current gap
}

// NewLazyProbBr attaches a LazyProbBr to r reusing its shared ProbBr and PerfectLink.
func NewLazyProbBr(r *node.Reactor, fanout int, seed int64) *LazyProbBr {
	b := &LazyProbBr{
		Reactor:    r,
		pb:         UseProbBr(r, fanout, seed),
		pl:         link.UsePerfect(r),
		gapTimeout: defaultGapTimeout,
		next:       make(map[node.ID]int),
		stored:     make(map[node.ID]map[int]lpbMsg),
		gapTicks:   make(map[node.ID]int),
	}
	r.On(b.onPBDeliver)
	r.On(b.onPLDeliver)
	r.On(b.onTick)
	return b
}

// UseLazyProbBr returns the shared LazyProbBr on r.
func UseLazyProbBr(r *node.Reactor, fanout int, seed int64) *LazyProbBr {
	return r.Use("broadcast.lazy_prob", func() *LazyProbBr {
		return NewLazyProbBr(r, fanout, seed)
	})
}

// Broadcast assigns the next sequence number and gossips payload via ProbBr.
func (b *LazyProbBr) Broadcast(payload any) {
	b.seq++
	b.pb.Broadcast(lpbMsg{sender: b.ID(), seq: b.seq, payload: payload})
}

func (b *LazyProbBr) onPBDeliver(ev PBDeliver) {
	m, ok := ev.Payload.(lpbMsg)
	if !ok {
		return
	}
	b.handleMsg(m, ev.From)
}

func (b *LazyProbBr) onPLDeliver(ev link.PLDeliver) {
	switch p := ev.Payload.(type) {
	case lpbReq:
		if m, ok := b.stored[p.sender][p.seq]; ok {
			b.pl.Send(ev.From, m)
		}
	case lpbMsg:
		b.handleMsg(p, ev.From)
	}
}

func (b *LazyProbBr) handleMsg(m lpbMsg, relay node.ID) {
	isNew := b.store(m)
	expected := b.nextSeq(m.sender)
	if m.seq < expected {
		return
	}
	if m.seq == expected {
		b.deliverInOrder(m.sender)
		return
	}
	if !isNew {
		return
	}
	if _, waiting := b.gapTicks[m.sender]; !waiting {
		b.gapTicks[m.sender] = 0
	}
	// Pull any missing sequence numbers between expected and m.seq.
	for missing := expected; missing < m.seq; missing++ {
		if _, ok := b.stored[m.sender][missing]; ok {
			continue
		}
		req := lpbReq{sender: m.sender, seq: missing}
		if relay != "" && relay != b.ID() {
			b.pl.Send(relay, req)
		}
		if m.sender != relay && m.sender != b.ID() {
			b.pl.Send(m.sender, req)
		}
	}
}

func (b *LazyProbBr) onTick(node.Tick) {
	for sender, ticks := range b.gapTicks {
		if !b.hasBufferedAbove(sender) {
			delete(b.gapTicks, sender)
			continue
		}
		ticks++
		if ticks < b.gapTimeout {
			b.gapTicks[sender] = ticks
			continue
		}
		// Skip permanently missing sequence number to avoid head-of-line blocking.
		b.next[sender] = b.nextSeq(sender) + 1
		delete(b.gapTicks, sender)
		b.deliverInOrder(sender)
	}
}

func (b *LazyProbBr) deliverInOrder(sender node.ID) {
	for {
		seq := b.nextSeq(sender)
		m, ok := b.stored[sender][seq]
		if !ok {
			if b.hasBufferedAbove(sender) {
				b.gapTicks[sender] = 0
			} else {
				delete(b.gapTicks, sender)
			}
			return
		}
		b.Emit(LPBDeliver{From: m.sender, Payload: m.payload})
		b.next[sender] = seq + 1
	}
}

func (b *LazyProbBr) hasBufferedAbove(sender node.ID) bool {
	expected := b.nextSeq(sender)
	for seq := range b.stored[sender] {
		if seq > expected {
			return true
		}
	}
	return false
}

func (b *LazyProbBr) nextSeq(sender node.ID) int {
	if b.next[sender] == 0 {
		return 1
	}
	return b.next[sender]
}

func (b *LazyProbBr) store(m lpbMsg) bool {
	if b.stored[m.sender] == nil {
		b.stored[m.sender] = make(map[int]lpbMsg)
	}
	if _, exists := b.stored[m.sender][m.seq]; exists {
		return false
	}
	b.stored[m.sender][m.seq] = m
	return true
}
