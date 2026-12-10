package messagebus

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
)

type handlerFunc func(ctx context.Context, payload any) (any, error)

type delivery struct {
	payload any
	call    *call // non-nil only for Endpoint calls
}

// Subscription is a registered handler with its own worker goroutine and
// bounded mailbox. Deliveries to one subscription run serially in enqueue order.
type Subscription struct {
	bus     *Bus
	subject string
	queue   string
	grouped bool
	handler handlerFunc
	ctx     context.Context
	cancel  context.CancelFunc
	mailbox chan delivery
	done    chan struct{}

	mu     sync.Mutex // protects active, count, and mailbox send/close
	active bool
	count  int // queued + executing
}

func (s *Subscription) Subject() string { return s.subject }

// Queue returns the queue group name, or "" for Subscribe and Endpoint servers.
func (s *Subscription) Queue() string { return s.queue }

// Done is closed after the worker has exited (no handler is running any more).
func (s *Subscription) Done() <-chan struct{} { return s.done }

// Unsubscribe stops new deliveries, discards queued ones, and cancels the
// handler context. It is idempotent and does not wait; use Done for that.
// A handler may unsubscribe itself but must not wait on its own Done.
func (s *Subscription) Unsubscribe() {
	b := s.bus
	b.mu.Lock()
	b.unsubscribeLocked(s)
	b.mu.Unlock()
}

func (b *Bus) subscribe(ctx context.Context, subject, queue string, grouped bool, h handlerFunc) (*Subscription, error) {
	if subject == "" {
		return nil, ErrInvalidSubject
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != Running {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if int(b.stats.workers.Load()) >= b.opts.MaxSubscriptions {
		return nil, ErrOverloaded
	}
	subctx, cancel := context.WithCancel(context.Background())
	s := &Subscription{
		bus:     b,
		subject: subject,
		queue:   queue,
		grouped: grouped,
		handler: h,
		ctx:     subctx,
		cancel:  cancel,
		mailbox: make(chan delivery, b.opts.MaxPendingMessages),
		done:    make(chan struct{}),
		active:  true,
	}
	t := b.topics[subject]
	if t == nil {
		t = &topic{groups: make(map[string]*queueGroup)}
		b.topics[subject] = t
	}
	if grouped {
		g := t.groups[queue]
		if g == nil {
			g = &queueGroup{}
			t.groups[queue] = g
		}
		g.members = append(g.members, s)
	} else {
		t.normal = append(t.normal, s)
	}
	b.subs[s] = struct{}{}
	b.stats.workers.Add(1)
	b.wg.Add(1)
	go s.run()
	return s, nil
}

func (b *Bus) enqueue(s *Subscription, d delivery) bool {
	s.mu.Lock()
	if !s.active || s.count >= b.opts.MaxPendingMessages {
		s.mu.Unlock()
		return false
	}
	// count includes a delivery dequeued by the worker but not yet completed,
	// so count < cap(mailbox) guarantees this send never blocks.
	s.count++
	b.stats.pendingMessages.Add(1)
	b.stats.enqueued.Add(1)
	s.mailbox <- d
	s.mu.Unlock()
	return true
}

func removeMember(xs []*Subscription, s *Subscription) []*Subscription {
	for i, v := range xs {
		if v == s {
			copy(xs[i:], xs[i+1:])
			xs[len(xs)-1] = nil
			return xs[:len(xs)-1]
		}
	}
	return xs
}

func (b *Bus) unsubscribeLocked(s *Subscription) {
	if _, ok := b.subs[s]; !ok {
		return
	}
	delete(b.subs, s)
	if t := b.topics[s.subject]; t != nil {
		if s.grouped {
			if g := t.groups[s.queue]; g != nil {
				if g.members = removeMember(g.members, s); len(g.members) == 0 {
					delete(t.groups, s.queue)
				}
			}
		} else {
			t.normal = removeMember(t.normal, s)
		}
		if len(t.normal) == 0 && len(t.groups) == 0 {
			delete(b.topics, s.subject)
		}
	}
	var discarded int64
	s.mu.Lock()
	if s.active {
		s.active = false
		s.cancel()
		close(s.mailbox)
		for range s.mailbox {
			s.count--
			discarded++
		}
	}
	s.mu.Unlock()
	if discarded > 0 {
		b.stats.pendingMessages.Add(-discarded)
		b.stats.discarded.Add(uint64(discarded))
	}
}

func (s *Subscription) run() {
	b := s.bus
	defer b.wg.Done()
	// The mailbox is closed only by unsubscribeLocked, which has already
	// removed s from routing, so no further cleanup is needed here.
	defer func() {
		b.stats.workers.Add(-1)
		close(s.done)
	}()
	for d := range s.mailbox {
		s.mu.Lock()
		// Skip deliveries of an unsubscribed worker and calls whose caller has
		// already given up: their result could only become a LateReply.
		skip := !s.active || (d.call != nil && (d.call.ctx.Err() != nil || d.call.state.Load() != callPending))
		if skip {
			s.count--
		}
		s.mu.Unlock()
		if skip {
			b.stats.pendingMessages.Add(-1)
			b.stats.discarded.Add(1)
			continue
		}
		s.invoke(d)
	}
}

func (s *Subscription) invoke(d delivery) {
	b := s.bus
	ctx, release := s.handlerContext(d)
	val, p, err := s.execute(ctx, d.payload)
	release()
	if d.call != nil {
		b.reply(d.call, result{val: val, err: err}) // before OnPanic: callers fail fast
	}
	s.mu.Lock()
	s.count--
	s.mu.Unlock()
	b.stats.pendingMessages.Add(-1)
	b.stats.handled.Add(1)
	if p != nil {
		b.stats.handlerPanics.Add(1)
		if b.opts.OnPanic != nil {
			func() {
				defer func() { _ = recover() }()
				b.opts.OnPanic(*p)
			}()
		}
	}
}

// handlerContext returns the subscription context for events. For calls it
// derives from the caller's context (values, deadline, cancellation) and is
// also canceled when the subscription ends.
func (s *Subscription) handlerContext(d delivery) (context.Context, func()) {
	if d.call == nil {
		return s.ctx, func() {}
	}
	ctx, cancel := context.WithCancel(d.call.ctx)
	stop := context.AfterFunc(s.ctx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

func (s *Subscription) execute(ctx context.Context, payload any) (val any, p *PanicInfo, err error) {
	defer func() {
		if r := recover(); r != nil {
			p = &PanicInfo{Subject: s.subject, Queue: s.queue, Value: r}
			if s.bus.opts.OnPanic != nil {
				p.Stack = debug.Stack()
			}
			val, err = nil, fmt.Errorf("%w: %v", ErrHandlerPanic, r)
		}
	}()
	val, err = s.handler(ctx, payload)
	return
}
