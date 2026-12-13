package msgbus

import (
	"context"
	"sort"
	"sync"
)

// Topic is a typed, fully asynchronous broadcast channel: every subscriber
// receives every message. Declare it once (typically as a package-level var in
// a contract package) and use it from anywhere in the process:
//
//	var OrderCreated = msgbus.NewTopic[OrderCreatedEvent]("event.order.created.v1")
//
//	sub, _ := OrderCreated.Subscribe(func(ctx context.Context, e OrderCreatedEvent) { ... })
//	_ = OrderCreated.Publish(OrderCreatedEvent{...})
//	sub.Unsubscribe()
//
// Delivery model, independent of every other topic:
//
//   - Publish appends the message to the topic's log and returns. It never
//     waits for a handler and never drops: memory grows if consumers are
//     slower than producers.
//   - All subscribers share that one log. Each has its own read position
//     (watermark) and consumes at its own pace, one message at a time, in
//     publish order. A message is released once every subscriber has taken it.
//   - Messages published while there is no subscriber are discarded. A new
//     subscriber sees only messages published after it subscribed.
//
// Slices, maps and pointers inside T are shared, not copied, and must be
// treated as read-only after Publish.
type Topic[T any] struct{ st *topicState[T] }

// NewTopic declares a broadcast Topic. Declaring the same subject again with
// the same mode and payload type returns a handle to the same topic. It panics
// if subject is invalid or was already declared as a Queue or with another
// payload type.
func NewTopic[T any](subject string) Topic[T] {
	return Topic[T]{st: declare[T](subject, kindBroadcast, &topicState[T]{subject: subject})}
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
// below it; it is held only for O(1)/O(subscribers) pointer and index updates,
// never while a handler runs, and is shared with no other topic.
type topicState[T any] struct {
	counters
	subject string

	mu   sync.Mutex
	log  ring[T] // seq range [log.base, log.end())
	subs []*bsub[T]
}

// bsub is a broadcast subscriber. next is its watermark: the sequence number
// of the next log entry it will take.
type bsub[T any] struct {
	Subscription
	t       *topicState[T]
	handler func(context.Context, T)
	next    uint64
	idle    bool // parked and waiting for wake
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
	s.log.push(v)
	for _, b := range s.subs {
		if b.idle {
			b.idle = false
			notify(b.wake)
		}
	}
	s.mu.Unlock()
}

// trimLocked releases log entries that every subscriber has taken.
func (s *topicState[T]) trimLocked() {
	lowest := s.log.end()
	for _, b := range s.subs {
		if b.next < lowest {
			lowest = b.next
		}
	}
	if n := int(lowest - s.log.base); n > 0 {
		s.log.drop(n)
	}
}

func (s *topicState[T]) subscribe(h func(context.Context, T)) *Subscription {
	b := &bsub[T]{t: s, handler: h, wake: make(chan struct{}, 1)}
	b.init(s.subject, func() { s.unsubscribe(b) })
	s.mu.Lock()
	b.next = s.log.end() // no history
	s.subs = append(s.subs, b)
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
	lag := s.log.end() - b.next
	s.trimLocked()
	s.mu.Unlock()
	s.discarded.Add(lag)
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
		if b.next < s.log.end() {
			v := s.log.at(b.next)
			wasOldest := b.next == s.log.base
			b.next++
			if wasOldest {
				s.trimLocked()
			}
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

// TopicStats is a point-in-time view of one Topic or Queue. Counters are read
// individually, so cross-field equations may be off by in-flight operations.
type TopicStats struct {
	Subject       string
	Kind          string // "Topic" (broadcast) or "Queue"
	Published     uint64 // accepted by Publish
	Handled       uint64 // handler invocations finished (including panicked ones)
	Discarded     uint64 // messages dropped for lack of subscribers or on Unsubscribe
	HandlerPanics uint64

	// Topic only.
	Subscribers int   // broadcast subscribers
	Retained    int   // messages still held in the shared log
	Lags        []int // unconsumed messages per subscriber

	// Queue only.
	Members int // consumers
	Idle    int // consumers waiting for work
	Pending int // messages waiting for an idle consumer
}

func (s *topicState[T]) snapshot() TopicStats {
	st := TopicStats{
		Subject:       s.subject,
		Kind:          string(kindBroadcast),
		Published:     s.published.Load(),
		Handled:       s.handled.Load(),
		Discarded:     s.discarded.Load(),
		HandlerPanics: s.panics.Load(),
	}
	s.mu.Lock()
	st.Subscribers = len(s.subs)
	st.Retained = s.log.n
	end := s.log.end()
	for _, b := range s.subs {
		st.Lags = append(st.Lags, int(end-b.next))
	}
	s.mu.Unlock()
	return st
}

// Stats returns a snapshot of every declared Topic and Queue, sorted by subject.
func Stats() []TopicStats {
	var out []TopicStats
	registry.Range(func(_, v any) bool {
		out = append(out, v.(entry).state.snapshot())
		return true
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Subject < out[j].Subject })
	return out
}
