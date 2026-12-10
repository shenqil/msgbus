package memory

import (
	"context"
	"strings"

	mb "example.com/messagebus"
)

type topic struct {
	normal []*subscription
	groups map[string]*queueGroup
}
type queueGroup struct {
	members []*subscription
	next    int
}
type dispatchResult struct{ matched, accepted int }

func (b *Bus) Publish(ctx context.Context, m *mb.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	size, err := b.validate(m)
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != Running {
		return mb.ErrClosed
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	b.stats.Published++
	if mb.IsInbox(m.Subject) {
		b.replyLocked(m, size)
		return nil
	}
	b.dispatchLocked(m, size)
	return nil
}

func (b *Bus) dispatchLocked(m *mb.Message, size int64) (r dispatchResult) {
	t := b.topics[m.Subject]
	if t == nil {
		return
	}
	for _, s := range t.normal {
		r.matched++
		if b.enqueueLocked(s, m, size) {
			r.accepted++
		} else {
			b.stats.Dropped++
		}
	}
	for _, g := range t.groups {
		n := len(g.members)
		if n == 0 {
			continue
		}
		r.matched++
		ok := false
		for i := 0; i < n; i++ {
			s := g.members[g.next]
			g.next = (g.next + 1) % n
			if b.enqueueLocked(s, m, size) {
				ok = true
				r.accepted++
				break
			}
		}
		if !ok {
			b.stats.Dropped++
		}
	}
	return
}

// validate accounts logical bytes plus a conservative per-object charge, not RSS.
func (b *Bus) validate(m *mb.Message) (int64, error) {
	if m == nil {
		return 0, mb.ErrInvalidMessage
	}
	if !mb.ValidSubject(m.Subject) || m.Subject == "_INBOX" {
		return 0, mb.ErrInvalidSubject
	}
	if m.Reply != "" && (!mb.ValidSubject(m.Reply) || m.Reply == "_INBOX") {
		return 0, mb.ErrInvalidSubject
	}
	if mb.IsInbox(m.Subject) && m.Reply != "" {
		return 0, mb.ErrInvalidMessage
	}
	limit := b.opts.MaxMessageBytes
	var size int64
	add := func(n int64) bool {
		if n > limit-size {
			return false
		}
		size += n
		return true
	}
	if !add(128) || !add(int64(len(m.Subject))) || !add(int64(len(m.Reply))) || !add(int64(len(m.Data))) {
		return 0, mb.ErrMessageTooLarge
	}
	for k, vs := range m.Header {
		if !validHeaderKey(k) {
			return 0, mb.ErrInvalidMessage
		}
		if !add(64) || !add(int64(len(k))) {
			return 0, mb.ErrMessageTooLarge
		}
		for _, v := range vs {
			if strings.ContainsAny(v, "\r\n\x00") {
				return 0, mb.ErrInvalidMessage
			}
			if !add(32) || !add(int64(len(v))) {
				return 0, mb.ErrMessageTooLarge
			}
		}
	}
	return size, nil
}
func validHeaderKey(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}
