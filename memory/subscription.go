package memory

import (
	"context"
	"runtime/debug"
	"strings"

	mb "example.com/messagebus"
)

type delivery struct {
	msg  *mb.Message
	size int64
}
type subscription struct {
	bus            *Bus
	subject, queue string
	handler        mb.Handler
	ctx            context.Context
	cancel         context.CancelFunc
	mailbox        chan delivery
	done           chan struct{}
	active         bool // protected by bus.mu
	count          int  // queued + executing
	bytes          int64
}

var _ mb.Subscription = (*subscription)(nil)

func (s *subscription) Subject() string       { return s.subject }
func (s *subscription) Queue() string         { return s.queue }
func (s *subscription) Done() <-chan struct{} { return s.done }
func (s *subscription) Unsubscribe() error {
	b := s.bus
	b.mu.Lock()
	defer b.mu.Unlock()
	b.unsubscribeLocked(s)
	return nil
}
func (b *Bus) Subscribe(ctx context.Context, subject string, h mb.Handler) (mb.Subscription, error) {
	return b.subscribe(ctx, subject, "", h)
}
func (b *Bus) QueueSubscribe(ctx context.Context, subject, queue string, h mb.Handler) (mb.Subscription, error) {
	if !mb.ValidQueue(queue) {
		return nil, mb.ErrInvalidQueue
	}
	return b.subscribe(ctx, subject, queue, h)
}
func (b *Bus) subscribe(ctx context.Context, subject, queue string, h mb.Handler) (mb.Subscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !mb.ValidSubject(subject) || mb.IsInbox(subject) {
		return nil, mb.ErrInvalidSubject
	}
	if h == nil {
		return nil, mb.ErrInvalidHandler
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != Running {
		return nil, mb.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.stats.Workers >= b.opts.MaxSubscriptions {
		return nil, mb.ErrOverloaded
	}
	subctx, cancel := context.WithCancel(context.Background())
	s := &subscription{bus: b, subject: strings.Clone(subject), queue: strings.Clone(queue), handler: h, ctx: subctx, cancel: cancel, mailbox: make(chan delivery, b.opts.MaxPendingMessages), done: make(chan struct{}), active: true}
	t := b.topics[subject]
	if t == nil {
		t = &topic{groups: make(map[string]*queueGroup)}
		b.topics[s.subject] = t
	}
	if queue == "" {
		t.normal = append(t.normal, s)
	} else {
		g := t.groups[queue]
		if g == nil {
			g = &queueGroup{}
			t.groups[s.queue] = g
		}
		g.members = append(g.members, s)
	}
	b.subs[s] = struct{}{}
	b.stats.Workers++
	b.wg.Add(1)
	go s.run()
	return s, nil
}
func (b *Bus) enqueueLocked(s *subscription, m *mb.Message, size int64) bool {
	if !s.active || s.count >= b.opts.MaxPendingMessages || size > b.opts.MaxPendingBytes-s.bytes || size > b.opts.MaxTotalPendingBytes-b.stats.PendingBytes {
		return false
	}
	// count includes any item dequeued by the worker but not yet released.
	// Hence count < channel capacity guarantees a free channel slot.
	d := delivery{msg: m.Clone(), size: size}
	s.count++
	s.bytes += size
	b.stats.PendingMessages++
	b.stats.PendingBytes += size
	b.stats.Enqueued++
	s.mailbox <- d
	return true
}
func (b *Bus) releaseLocked(s *subscription, d delivery) {
	s.count--
	s.bytes -= d.size
	b.stats.PendingMessages--
	b.stats.PendingBytes -= d.size
}
func removeMember(xs []*subscription, s *subscription) ([]*subscription, int) {
	for i, v := range xs {
		if v == s {
			copy(xs[i:], xs[i+1:])
			xs[len(xs)-1] = nil
			return xs[:len(xs)-1], i
		}
	}
	return xs, -1
}
func (b *Bus) unsubscribeLocked(s *subscription) {
	if !s.active {
		return
	}
	s.active = false
	delete(b.subs, s)
	t := b.topics[s.subject]
	if s.queue == "" {
		t.normal, _ = removeMember(t.normal, s)
	} else {
		g := t.groups[s.queue]
		var idx int
		g.members, idx = removeMember(g.members, s)
		if len(g.members) == 0 {
			delete(t.groups, s.queue)
		} else {
			if idx >= 0 && idx < g.next {
				g.next--
			}
			g.next %= len(g.members)
		}
	}
	if len(t.normal) == 0 && len(t.groups) == 0 {
		delete(b.topics, s.subject)
	}
	// Only this lock protects send/close. The worker never sends to mailbox.
	s.cancel()
	close(s.mailbox)
	for d := range s.mailbox {
		b.releaseLocked(s, d)
		b.stats.Discarded++
	}
}
func (s *subscription) run() {
	b := s.bus
	defer b.wg.Done()
	defer func() { b.mu.Lock(); b.unsubscribeLocked(s); b.stats.Workers--; close(s.done); b.mu.Unlock() }()
	for d := range s.mailbox {
		b.mu.Lock()
		if !s.active {
			b.releaseLocked(s, d)
			b.stats.Discarded++
			b.mu.Unlock()
			continue
		}
		// This is the execution-start linearization point. Unsubscribe may now cancel ctx.
		b.mu.Unlock()
		s.invoke(d)
	}
}
func (s *subscription) invoke(d delivery) {
	b := s.bus
	ctx, cancel := context.WithCancel(s.ctx)
	var panicked bool
	var recovered any
	var stack []byte
	defer func() {
		if panicked && b.opts.OnPanic != nil {
			defer func() { _ = recover() }()
			b.opts.OnPanic(s.subject, s.queue, recovered, stack)
		}
	}()
	defer cancel()
	defer func() {
		if p := recover(); p != nil {
			panicked = true
			recovered = p
			if b.opts.OnPanic != nil {
				stack = debug.Stack()
			}
		}
		b.mu.Lock()
		b.releaseLocked(s, d)
		b.stats.Handled++
		if panicked {
			b.stats.HandlerPanics++
		}
		b.mu.Unlock()
	}()
	s.handler(ctx, d.msg)
}
