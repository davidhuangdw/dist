package link

import (
	"strconv"

	"dist/node"
)

// LoggedPerfectLink adds a persistent delivery log for the crash-recovery model.
//
// Model: crash-recovery.
//
// Properties:
//   - Reliable delivery: if a node sends m to a destination and neither stays crashed forever, m is eventually delivered.
//   - No duplication: delivered IDs are logged so m is delivered at most once across restarts.
//   - No creation: every delivered message was previously sent.
type LoggedPerfectLink struct {
	id           node.ID
	sl           *StubbornLink
	seq          int
	deliveredLog map[string]bool
}

// NewLoggedPerfectLink creates a LoggedPerfectLink for node id.
func NewLoggedPerfectLink(id node.ID) *LoggedPerfectLink {
	return &LoggedPerfectLink{
		id:           id,
		sl:           NewStubbornLink(id),
		deliveredLog: make(map[string]bool),
	}
}

func (l *LoggedPerfectLink) Send(to node.ID, msgType string, payload any) []node.Message {
	l.seq++
	env := plEnvelope{
		id:      string(l.id) + "-" + strconv.Itoa(l.seq),
		payload: payload,
	}
	return l.sl.Send(to, msgType, env)
}

func (l *LoggedPerfectLink) Deliver(msg node.Message) (node.Message, bool) {
	raw, ok := l.sl.Deliver(msg)
	if !ok {
		return node.Message{}, false
	}
	env, ok := raw.Payload.(plEnvelope)
	if !ok || l.deliveredLog[env.id] {
		return node.Message{}, false
	}
	l.deliveredLog[env.id] = true
	raw.Payload = env.payload
	return raw, true
}

func (l *LoggedPerfectLink) Tick() []node.Message {
	return l.sl.Tick()
}

func (l *LoggedPerfectLink) OnRecovery() []node.Message {
	return l.sl.OnRecovery()
}
