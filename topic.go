package msgbus

import (
	"context"
	"reflect"
	"sort"
	"sync"
)

// Topic is a typed, fully asynchronous broadcast channel: every subscriber
// receives every message. Declare it once (typically as a package-level var in
// a contract package) and use it from anywhere in the process:
//
//	var OrderCreated = msgbus.NewTopic[OrderCreatedEvent]("event.order.created.v1", 0)
//
//	sub, _ := OrderCreated.Subscribe(func(ctx context.Context, e OrderCreatedEvent) { ... })
//	_ = OrderCreated.Publish(OrderCreatedEvent{...})
//	sub.Unsubscribe()
//
// Delivery model, independent of every other topic:
//
//   - Publish puts the message into every subscriber's own queue and returns.
//     It never waits for a handler.
//   - Each subscriber consumes its own queue at its own pace, one message at a
//     time, in publish order. A slow subscriber never delays the others.
//   - maxLen limits each subscriber's queue (messages waiting, not counting the
//     one being handled). When a subscriber's queue is full, new messages are
//     dropped for that subscriber only. maxLen 0 means no limit: nothing is
//     ever dropped and memory grows until consumers catch up.
//   - Messages published while there is no subscriber are discarded. A new
//     subscriber sees only messages published after it subscribed.
//
// Slices, maps and pointers inside T are shared, not copied, and must be
// treated as read-only after Publish.
type Topic[T any] struct{ st *topicState[T] }

// NewTopic declares a broadcast Topic with a per-subscriber queue limit
// (0 = unlimited). Declaring the same subject again with the same mode,
// payload type and maxLen returns a handle to the same topic. It panics if
// subject is invalid, maxLen is negative, or the subject was already declared
// as a Queue or with a different payload type or maxLen.
func NewTopic[T any](subject string, maxLen int) Topic[T] {
	typ := reflect.TypeFor[T]()
	return Topic[T]{st: declare(subject, kindBroadcast, typ, describe(kindBroadcast, typ), maxLen, &topicState[T]{subject: subject, maxLen: maxLen})}
}

// Subject returns the declared subject.
func (t Topic[T]) Subject() string {
	if t.st == nil {
		return ""
	}
	return t.st.subject
}

// Publish hands v to the topic and returns immediately. A nil error means v
// was accepted, not that anyone received or processed it.
func (t Topic[T]) Publish(v T) error {
	if t.st == nil {
		return ErrInvalidSubject
	}
	t.st.publish(v)
	return nil
}

// Subscribe registers a handler that receives every message published after
// this call, in order, one at a time.
func (t Topic[T]) Subscribe(h func(context.Context, T)) (*Subscription, error) {
	if t.st == nil {
		return nil, ErrInvalidSubject
	}
	if h == nil {
		return nil, ErrInvalidHandler
	}
	return t.st.subscribe(h), nil
}

// Stats returns a snapshot of this topic.
func (t Topic[T]) Stats() TopicStats {
	if t.st == nil {
		return TopicStats{}
	}
	return t.st.snapshot()
}

// topicState is the whole state of one broadcast topic. mu guards everything
// below it; it is held only for O(subscribers) queue appends and flag updates,
// never while a handler runs, and is shared with no other topic.
type topicState[T any] struct {
	counters
	subject string
	maxLen  int // per-subscriber queue limit; 0 = unlimited

	mu   sync.Mutex
	subs []*bsub[T]
}

// bsub is a broadcast subscriber with its own queue.
type bsub[T any] struct {
	Subscription
	t       *topicState[T]
	handler func(context.Context, T)
	q       ring[T] // messages waiting for this subscriber
	idle    bool    // parked and waiting for wake
	removed bool
	wake    chan struct{}
}

func (s *topicState[T]) publish(v T) {
	s.published.Add(1)
	s.mu.Lock()
	if len(s.subs) == 0 {
		s.mu.Unlock()
		s.discarded.Add(1)
		return
	}
	var dropped uint64
	for _, b := range s.subs {
		if s.maxLen > 0 && b.q.n >= s.maxLen {
			dropped++
			continue
		}
		b.q.push(v)
		if b.idle {
			b.idle = false
			notify(b.wake)
		}
	}
	s.mu.Unlock()
	if dropped > 0 {
		s.dropped.Add(dropped)
	}
}

func (s *topicState[T]) subscribe(h func(context.Context, T)) *Subscription {
	b := &bsub[T]{t: s, handler: h, wake: make(chan struct{}, 1)}
	b.init(s.subject, func() { s.unsubscribe(b) })
	s.mu.Lock()
	s.subs = append(s.subs, b) // no history: the queue starts empty
	s.mu.Unlock()
	go b.run()
	return &b.Subscription
}

func (s *topicState[T]) unsubscribe(b *bsub[T]) {
	s.mu.Lock()
	if b.removed {
		s.mu.Unlock()
		return
	}
	b.removed = true
	s.subs = removeSub(s.subs, b)
	lost := uint64(b.q.n)
	b.q = ring[T]{} // release the backlog now
	s.mu.Unlock()
	s.discarded.Add(lost)
	b.cancel()
}

func (b *bsub[T]) run() {
	defer close(b.done)
	s := b.t
	for {
		s.mu.Lock()
		if b.removed {
			s.mu.Unlock()
			return
		}
		if b.q.n > 0 {
			v := b.q.pop()
			s.mu.Unlock()
			runHandler(&s.counters, &b.Subscription, b.handler, v)
			continue
		}
		b.idle = true
		s.mu.Unlock()
		select {
		case <-b.wake:
		case <-b.ctx.Done():
		}
	}
}

// TopicStats is a point-in-time view of one Topic, Queue or Endpoint. Counters are read
// individually, so cross-field equations may be off by in-flight operations.
type TopicStats struct {
	Subject       string
	Kind          string // "Topic" (broadcast), "Queue" or "Endpoint"
	MaxLen        int    // declared queue limit; 0 = unlimited
	Published     uint64 // accepted by Publish
	Handled       uint64 // handler invocations finished (including panicked ones)
	Dropped       uint64 // messages (per recipient) refused because a queue was full
	Discarded     uint64 // messages (per recipient) discarded for lack of subscribers or on Unsubscribe
	HandlerPanics uint64

	// Topic only.
	Subscribers int   // broadcast subscribers
	Lags        []int // messages waiting per subscriber

	// Queue and Endpoint only.
	Members int // consumers
	Idle    int // consumers waiting for work
	Pending int // messages waiting for an idle consumer
}

func (s *topicState[T]) snapshot() TopicStats {
	st := TopicStats{
		Subject:       s.subject,
		Kind:          string(kindBroadcast),
		MaxLen:        s.maxLen,
		Published:     s.published.Load(),
		Handled:       s.handled.Load(),
		Dropped:       s.dropped.Load(),
		Discarded:     s.discarded.Load(),
		HandlerPanics: s.panics.Load(),
	}
	s.mu.Lock()
	st.Subscribers = len(s.subs)
	for _, b := range s.subs {
		st.Lags = append(st.Lags, b.q.n)
	}
	s.mu.Unlock()
	return st
}

// Stats returns a snapshot of every declared Topic, Queue and Endpoint, sorted by subject.
func Stats() []TopicStats {
	var out []TopicStats
	registry.Range(func(_, v any) bool {
		out = append(out, v.(entry).state.snapshot())
		return true
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Subject < out[j].Subject })
	return out
}
