package msgbus

import (
	"context"
	"math/rand/v2"
	"reflect"
	"sync"
)

// Queue is a typed, fully asynchronous work queue: every message is handled by
// exactly one subscriber. Declare it once and use it from anywhere in the process:
//
//	var SendEmail = msgbus.NewQueue[SendEmailTask]("task.email.send.v1", 0)
//
//	for i := 0; i < 4; i++ {
//	    SendEmail.Subscribe(func(ctx context.Context, t SendEmailTask) { ... })
//	}
//	_ = SendEmail.Publish(SendEmailTask{...})
//
// Delivery model, independent of every other topic:
//
//   - Publish hands the message over and returns. It never waits for a handler.
//   - If some subscribers are idle, the message goes to a random idle one.
//     If all are busy, it waits in the queue and the first subscriber to
//     become idle takes it, oldest message first.
//   - maxLen limits the number of waiting messages (not those being handled).
//     When the queue is full, new messages are dropped. maxLen 0 means no
//     limit: nothing is ever dropped and memory grows until consumers catch up.
//   - Each subscriber runs one message at a time; the number of subscribers is
//     the concurrency. Completion order across subscribers is not guaranteed.
//   - Messages published while there is no subscriber are discarded. When the
//     last subscriber leaves, whatever is still waiting is discarded too.
//
// Slices, maps and pointers inside T are shared, not copied, and must be
// treated as read-only after Publish.
type Queue[T any] struct{ st *queueState[T] }

// NewQueue declares a work Queue with a limit on waiting messages (0 =
// unlimited). Declaring the same subject again with the same mode, payload
// type and maxLen returns a handle to the same queue. It panics if subject is
// invalid, maxLen is negative, or the subject was already declared as a Topic
// or with a different payload type or maxLen.
func NewQueue[T any](subject string, maxLen int) Queue[T] {
	typ := reflect.TypeFor[T]()
	return Queue[T]{st: declare(subject, kindQueue, typ, describe(kindQueue, typ), maxLen, &queueState[T]{subject: subject, kind: kindQueue, maxLen: maxLen})}
}

// Subject returns the declared subject.
func (q Queue[T]) Subject() string {
	if q.st == nil {
		return ""
	}
	return q.st.subject
}

// Publish hands v to the queue and returns immediately. A nil error means v
// was accepted, not that anyone received or processed it.
func (q Queue[T]) Publish(v T) error {
	if q.st == nil {
		return ErrInvalidSubject
	}
	q.st.publish(v)
	return nil
}

// Subscribe adds a consumer. Call it several times to consume concurrently.
func (q Queue[T]) Subscribe(h func(context.Context, T)) (*Subscription, error) {
	if q.st == nil {
		return nil, ErrInvalidSubject
	}
	if h == nil {
		return nil, ErrInvalidHandler
	}
	return q.st.subscribe(h), nil
}

// Stats returns a snapshot of this queue.
func (q Queue[T]) Stats() TopicStats {
	if q.st == nil {
		return TopicStats{}
	}
	return q.st.snapshot()
}

// queueState is the whole state of one queue (also used by Endpoint, whose
// items are RPC calls); mu is shared with no other topic and is never held
// while a handler runs.
type queueState[T any] struct {
	counters
	subject string
	kind    kind
	maxLen  int // limit on waiting messages; 0 = unlimited

	// reject, if set, is told about every item the queue refuses or throws
	// away without running it, so an Endpoint can fail the waiting caller.
	// It is always called outside mu.
	reject func(T, error)

	mu      sync.Mutex
	pending ring[T] // messages waiting for an idle member
	members []*member[T]
	idle    []*member[T] // parked members; pending is empty whenever this is not
}

// member is one consumer.
type member[T any] struct {
	Subscription
	t       *queueState[T]
	handler func(context.Context, T)
	slot    T    // message handed off directly by publish
	has     bool // slot is occupied
	idle    bool // parked in t.idle
	removed bool
	wake    chan struct{}
}

func (s *queueState[T]) rejectItem(v T, err error) {
	if s.reject != nil {
		s.reject(v, err)
	}
}

func (s *queueState[T]) publish(v T) {
	s.published.Add(1)
	s.mu.Lock()
	if len(s.members) == 0 {
		s.mu.Unlock()
		s.discarded.Add(1)
		s.rejectItem(v, ErrNoResponders)
		return
	}
	ok := s.dispatchLocked(v)
	s.mu.Unlock()
	if !ok {
		s.dropped.Add(1)
		s.rejectItem(v, ErrOverloaded)
	}
}

// dispatchLocked gives v to a random idle member, or parks it in pending.
// It reports false if every member is busy and the queue is full.
func (s *queueState[T]) dispatchLocked(v T) bool {
	n := len(s.idle)
	if n == 0 {
		if s.maxLen > 0 && s.pending.n >= s.maxLen {
			return false
		}
		s.pending.push(v)
		return true
	}
	i := rand.IntN(n)
	m := s.idle[i]
	s.idle[i] = s.idle[n-1]
	s.idle[n-1] = nil
	s.idle = s.idle[:n-1]
	m.idle = false
	m.slot, m.has = v, true
	notify(m.wake)
	return true
}

func (s *queueState[T]) subscribe(h func(context.Context, T)) *Subscription {
	m := &member[T]{t: s, handler: h, wake: make(chan struct{}, 1)}
	m.init(s.subject, func() { s.unsubscribe(m) })
	s.mu.Lock()
	s.members = append(s.members, m)
	s.mu.Unlock()
	go m.run()
	return &m.Subscription
}

func (s *queueState[T]) unsubscribe(m *member[T]) {
	s.mu.Lock()
	if m.removed {
		s.mu.Unlock()
		return
	}
	m.removed = true
	s.members = removeSub(s.members, m)
	if m.idle {
		s.idle = removeSub(s.idle, m)
		m.idle = false
	}
	var lost, dropped uint64
	var refused []T // items to reject with ErrNoResponders
	var overflow *T // item to reject with ErrOverloaded
	switch {
	case len(s.members) == 0:
		// Last consumer gone: nobody is left to take what is waiting.
		lost = uint64(s.pending.n)
		if s.reject != nil {
			for s.pending.n > 0 {
				refused = append(refused, s.pending.pop())
			}
			if m.has {
				refused = append(refused, m.slot)
			}
		}
		if m.has {
			lost++
		}
		var zero T
		m.slot, m.has = zero, false
		s.pending = ring[T]{}
	case m.has:
		// Handed a message but not yet started it: give it to someone else.
		v := m.slot
		var zero T
		m.slot, m.has = zero, false
		if !s.dispatchLocked(v) {
			dropped++
			overflow = &v
		}
	}
	s.mu.Unlock()
	s.discarded.Add(lost)
	s.dropped.Add(dropped)
	for _, v := range refused {
		s.rejectItem(v, ErrNoResponders)
	}
	if overflow != nil {
		s.rejectItem(*overflow, ErrOverloaded)
	}
	m.cancel()
}

func (m *member[T]) run() {
	defer close(m.done)
	s := m.t
	for {
		var v T
		got := false
		s.mu.Lock()
		if m.removed {
			s.mu.Unlock()
			return
		}
		if m.has {
			var zero T
			v, m.slot, m.has, got = m.slot, zero, false, true
		} else if s.pending.n > 0 {
			v, got = s.pending.pop(), true
		}
		if got {
			s.mu.Unlock()
			runHandler(&s.counters, &m.Subscription, m.handler, v)
			continue
		}
		m.idle = true
		s.idle = append(s.idle, m)
		s.mu.Unlock()
		select {
		case <-m.wake:
		case <-m.ctx.Done():
		}
	}
}

func (s *queueState[T]) snapshot() TopicStats {
	st := TopicStats{
		Subject:       s.subject,
		Kind:          string(s.kind),
		MaxLen:        s.maxLen,
		Published:     s.published.Load(),
		Handled:       s.handled.Load(),
		Dropped:       s.dropped.Load(),
		Discarded:     s.discarded.Load(),
		HandlerPanics: s.panics.Load(),
	}
	s.mu.Lock()
	st.Members = len(s.members)
	st.Idle = len(s.idle)
	st.Pending = s.pending.n
	s.mu.Unlock()
	return st
}
