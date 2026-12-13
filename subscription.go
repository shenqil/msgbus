package msgbus

import (
	"context"
	"runtime/debug"
	"sync/atomic"
)

// Subscription is a registered handler with its own worker goroutine.
// Deliveries to one subscription run serially, in order.
type Subscription struct {
	subject string
	ctx     context.Context
	cancel  context.CancelFunc
	done    chan struct{}
	unsub   func() // idempotent; installed by Subscribe
}

func (s *Subscription) init(subject string, unsub func()) {
	s.subject = subject
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.done = make(chan struct{})
	s.unsub = unsub
}

func (s *Subscription) Subject() string { return s.subject }

// Done is closed after the worker has exited (no handler is running any more).
func (s *Subscription) Done() <-chan struct{} { return s.done }

// Unsubscribe stops new deliveries, discards this subscription's unconsumed
// backlog (a Queue's backlog is shared and stays with the queue), and
// cancels the handler context. It is idempotent and does not wait; use Done
// for that. A handler may unsubscribe itself but must not wait on its own Done.
func (s *Subscription) Unsubscribe() { s.unsub() }

// PanicInfo describes a recovered handler panic. Stack is captured only when a hook is set.
type PanicInfo struct {
	Subject string
	Value   any
	Stack   []byte
}

var onPanic atomic.Pointer[func(PanicInfo)]

// SetOnPanic installs a process-wide hook called, on the panicking worker's
// goroutine and outside any bus lock, after a handler panic was recovered.
// Panics inside the hook are recovered too. Pass nil to remove it.
func SetOnPanic(f func(PanicInfo)) {
	if f == nil {
		onPanic.Store(nil)
		return
	}
	onPanic.Store(&f)
}

func reportPanic(subject string, r any) {
	f := onPanic.Load()
	if f == nil {
		return
	}
	defer func() { _ = recover() }()
	(*f)(PanicInfo{Subject: subject, Value: r, Stack: debug.Stack()})
}

func removeSub[S comparable](xs []S, target S) []S {
	for i, v := range xs {
		if v == target {
			copy(xs[i:], xs[i+1:])
			var zero S
			xs[len(xs)-1] = zero
			return xs[:len(xs)-1]
		}
	}
	return xs
}

// notify wakes a parked worker. The channel has capacity 1, so it never blocks.
func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// counters are per-topic totals, kept atomic so handlers can update them outside the topic lock.
type counters struct {
	published, handled, discarded, dropped, panics atomic.Uint64
}

// runHandler calls h with panic isolation and accounting.
func runHandler[T any](c *counters, sub *Subscription, h func(context.Context, T), v T) {
	defer c.handled.Add(1)
	defer func() {
		if r := recover(); r != nil {
			c.panics.Add(1)
			reportPanic(sub.subject, r)
		}
	}()
	h(sub.ctx, v)
}
