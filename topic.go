package msgbus

import (
	"context"
	"reflect"
	"sync/atomic"
)

// Topic is a typed event channel. Declare it once (typically as a package-level
// var in the owning module's contract package) and share it with publishers
// and subscribers:
//
//	var OrderCreated = msgbus.NewTopic[OrderCreatedEvent]("event.order.created.v1")
//
// Payloads are copied directly into typed per-subscriber mailboxes with zero
// heap allocations; reference fields (slices, maps, pointers) are shared and
// must be treated as read-only after Publish.
type Topic[T any] struct{ subject string }

// NewTopic declares a Topic. It panics if subject is invalid or was already
// declared with a different kind or payload type.
func NewTopic[T any](subject string) Topic[T] {
	declare(subject, declaration{kind: "Topic", req: reflect.TypeFor[T]()})
	return Topic[T]{subject: subject}
}

// Subject returns the declared subject.
func (t Topic[T]) Subject() string { return t.subject }

// Publish delivers v asynchronously to every Subscribe handler and to one
// member of every queue group. A nil error means the publish was accepted,
// not that any handler received or processed it.
func (t Topic[T]) Publish(ctx context.Context, b *Bus, v T) error {
	if t.subject == "" {
		return ErrInvalidSubject
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	b.mu.RLock()
	if b.state != Running {
		b.mu.RUnlock()
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		b.mu.RUnlock()
		return err
	}
	b.stats.published.Add(1)
	if raw := b.topics[t.subject]; raw != nil {
		raw.(*topicRoute[T]).dispatch(b, v)
	}
	b.mu.RUnlock()
	return nil
}

// Subscribe registers a broadcast handler: each subscription receives every event.
func (t Topic[T]) Subscribe(ctx context.Context, b *Bus, h func(context.Context, T)) (*Subscription, error) {
	if t.subject == "" {
		return nil, ErrInvalidSubject
	}
	if h == nil {
		return nil, ErrInvalidHandler
	}
	return subscribeTopic(ctx, b, t.subject, "", false, h)
}

// QueueSubscribe registers a load-balanced handler: each event goes to one
// non-full member of the (topic, queue) group via atomic round-robin. Call it
// several times with the same queue to consume concurrently.
func (t Topic[T]) QueueSubscribe(ctx context.Context, b *Bus, queue string, h func(context.Context, T)) (*Subscription, error) {
	if t.subject == "" {
		return nil, ErrInvalidSubject
	}
	if !validQueue(queue) {
		return nil, ErrInvalidQueue
	}
	if h == nil {
		return nil, ErrInvalidHandler
	}
	return subscribeTopic(ctx, b, t.subject, queue, true, h)
}

type topicRoute[T any] struct {
	normal []*topicSub[T]
	groups map[string]*topicGroup[T]
}

func (tr *topicRoute[T]) queueGroupCount() int { return len(tr.groups) }

type topicGroup[T any] struct {
	members []*topicSub[T]
	next    atomic.Uint64
}

type topicSub[T any] struct {
	Subscription
	handler func(context.Context, T)
	mailbox chan T
}

func subscribeTopic[T any](ctx context.Context, b *Bus, subject, queue string, grouped bool, h func(context.Context, T)) (*Subscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.canSubscribeLocked(ctx); err != nil {
		return nil, err
	}

	ts := &topicSub[T]{
		handler: h,
		mailbox: make(chan T, b.opts.MaxPendingMessages),
	}
	tr, _ := b.topics[subject].(*topicRoute[T])
	if tr == nil {
		tr = &topicRoute[T]{groups: make(map[string]*topicGroup[T])}
		b.topics[subject] = tr
	}
	if grouped {
		g := tr.groups[queue]
		if g == nil {
			g = &topicGroup[T]{}
			tr.groups[queue] = g
		}
		g.members = append(g.members, ts)
	} else {
		tr.normal = append(tr.normal, ts)
	}

	b.registerSubLocked(&ts.Subscription, subject, queue, func() {
		if cur, _ := b.topics[subject].(*topicRoute[T]); cur != nil {
			if grouped {
				if g := cur.groups[queue]; g != nil {
					if g.members = removeSub(g.members, ts); len(g.members) == 0 {
						delete(cur.groups, queue)
					}
				}
			} else {
				cur.normal = removeSub(cur.normal, ts)
			}
			if len(cur.normal) == 0 && len(cur.groups) == 0 {
				delete(b.topics, subject)
			}
		}
		var discarded int64
		ts.mu.Lock()
		if ts.active {
			ts.active = false
			ts.cancel()
			close(ts.mailbox)
			for range ts.mailbox {
				ts.count--
				discarded++
			}
		}
		ts.mu.Unlock()
		if discarded > 0 {
			b.stats.pendingMessages.Add(-discarded)
			b.stats.discarded.Add(uint64(discarded))
		}
	})
	go ts.run()
	return &ts.Subscription, nil
}

func (tr *topicRoute[T]) dispatch(b *Bus, v T) {
	for _, ts := range tr.normal {
		if !ts.enqueue(b, v) {
			b.stats.dropped.Add(1)
		}
	}
	for _, g := range tr.groups {
		n := len(g.members)
		start := int((g.next.Add(1) - 1) % uint64(n))
		ok := false
		for i := 0; i < n; i++ {
			if g.members[(start+i)%n].enqueue(b, v) {
				ok = true
				break
			}
		}
		if !ok {
			b.stats.dropped.Add(1)
		}
	}
}

func (ts *topicSub[T]) enqueue(b *Bus, v T) bool {
	ts.mu.Lock()
	if !ts.active || ts.count >= b.opts.MaxPendingMessages {
		ts.mu.Unlock()
		return false
	}
	// count includes an event dequeued by the worker but not yet completed,
	// so count < cap(mailbox) guarantees this send never blocks.
	ts.count++
	b.stats.pendingMessages.Add(1)
	b.stats.enqueued.Add(1)
	ts.mailbox <- v
	ts.mu.Unlock()
	return true
}

func (ts *topicSub[T]) run() {
	b := ts.bus
	defer b.finishWorker(&ts.Subscription)
	for v := range ts.mailbox {
		ts.mu.Lock()
		skip := !ts.active
		if skip {
			ts.count--
		}
		ts.mu.Unlock()
		if skip {
			b.stats.pendingMessages.Add(-1)
			b.stats.discarded.Add(1)
			continue
		}
		p := ts.execute(v)
		ts.mu.Lock()
		ts.count--
		ts.mu.Unlock()
		b.stats.pendingMessages.Add(-1)
		b.stats.handled.Add(1)
		if p != nil {
			b.stats.handlerPanics.Add(1)
			b.invokeOnPanic(p)
		}
	}
}

func (ts *topicSub[T]) execute(v T) (p *PanicInfo) {
	defer func() {
		if r := recover(); r != nil {
			p = ts.bus.newPanicInfo(ts.subject, ts.queue, r)
		}
	}()
	ts.handler(ts.ctx, v)
	return nil
}
