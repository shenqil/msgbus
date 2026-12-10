package msgbus

import (
	"context"
	"runtime/debug"
	"sync"
)

// Subscription is a registered handler with its own worker goroutine and
// bounded mailbox. Deliveries to one subscription run serially in enqueue order.
type Subscription struct {
	bus     *Bus
	subject string
	queue   string
	ctx     context.Context
	cancel  context.CancelFunc
	done    chan struct{}

	mu     sync.Mutex // protects active, count, and mailbox send/close
	active bool
	count  int // queued + executing

	unsub func() // executed once under b.mu.Lock() by unsubscribeLocked
}

func (s *Subscription) Subject() string { return s.subject }

// Queue returns the queue group name, or "" for Subscribe and Endpoint servers.
func (s *Subscription) Queue() string { return s.queue }

// Done is closed after the worker has exited (no handler is running any more).
func (s *Subscription) Done() <-chan struct{} { return s.done }

// Unsubscribe stops new deliveries, discards queued events (or fails over /
// aborts queued Endpoint calls), and cancels the handler context. It is
// idempotent and does not wait; use Done for that.
// A handler may unsubscribe itself but must not wait on its own Done.
func (s *Subscription) Unsubscribe() {
	b := s.bus
	b.mu.Lock()
	b.unsubscribeLocked(s)
	b.mu.Unlock()
}

func (b *Bus) canSubscribeLocked(ctx context.Context) error {
	if b.state != Running {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if int(b.stats.workers.Load()) >= b.opts.MaxSubscriptions {
		return ErrOverloaded
	}
	return nil
}

func (b *Bus) registerSubLocked(s *Subscription, subject, queue string, unsub func()) {
	subctx, cancel := context.WithCancel(context.Background())
	s.bus = b
	s.subject = subject
	s.queue = queue
	s.ctx = subctx
	s.cancel = cancel
	s.done = make(chan struct{})
	s.active = true
	s.unsub = unsub
	b.subs[s] = struct{}{}
	b.stats.workers.Add(1)
	b.wg.Add(1)
}

func (b *Bus) unsubscribeLocked(s *Subscription) {
	if _, ok := b.subs[s]; !ok {
		return
	}
	delete(b.subs, s)
	s.unsub()
}

// finishWorker marks a worker exited. It must never acquire b.mu after
// decrementing stats.workers, because Close may call wg.Wait while holding
// b.mu once stats.workers reaches 0.
func (b *Bus) finishWorker(s *Subscription) {
	b.stats.workers.Add(-1)
	close(s.done)
	b.wg.Done()
}

// callContext derives a handler context from callerCtx (values, deadline,
// cancellation) that is also canceled when subCtx ends.
func callContext(subCtx, callerCtx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(callerCtx)
	stop := context.AfterFunc(subCtx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

func (b *Bus) newPanicInfo(subject, queue string, r any) *PanicInfo {
	p := &PanicInfo{Subject: subject, Queue: queue, Value: r}
	if b.opts.OnPanic != nil {
		p.Stack = debug.Stack()
	}
	return p
}

func (b *Bus) invokeOnPanic(p *PanicInfo) {
	if b.opts.OnPanic != nil {
		func() {
			defer func() { _ = recover() }()
			b.opts.OnPanic(*p)
		}()
	}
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
