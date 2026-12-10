package messagebus

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Options configures a Bus. Zero fields use DefaultOptions; negative values are invalid.
type Options struct {
	MaxPendingMessages int           // per subscription, queued + executing
	MaxSubscriptions   int           // live workers (including ones still exiting)
	MaxPendingRequests int           // in-flight Endpoint calls
	RequestTimeout     time.Duration // applied to Call when ctx has no deadline
	OnPanic            func(PanicInfo)
}

// PanicInfo describes a recovered handler panic. Stack is captured only when OnPanic is set.
type PanicInfo struct {
	Subject string
	Queue   string // "" for Subscribe and Endpoint servers
	Value   any
	Stack   []byte
}

func DefaultOptions() Options {
	return Options{
		MaxPendingMessages: 256,
		MaxSubscriptions:   1024,
		MaxPendingRequests: 4096,
		RequestTimeout:     5 * time.Second,
	}
}

func normalize(o Options) (Options, error) {
	d := DefaultOptions()
	if o.MaxPendingMessages == 0 {
		o.MaxPendingMessages = d.MaxPendingMessages
	}
	if o.MaxSubscriptions == 0 {
		o.MaxSubscriptions = d.MaxSubscriptions
	}
	if o.MaxPendingRequests == 0 {
		o.MaxPendingRequests = d.MaxPendingRequests
	}
	if o.RequestTimeout == 0 {
		o.RequestTimeout = d.RequestTimeout
	}
	if o.MaxPendingMessages < 1 || o.MaxSubscriptions < 1 || o.MaxPendingRequests < 1 || o.RequestTimeout < 1 {
		return o, fmt.Errorf("messagebus: options must be positive")
	}
	return o, nil
}

type State string

const (
	Running State = "running"
	Closing State = "closing"
	Closed  State = "closed"
)

// Stats is a point-in-time view. Counters are read individually, so
// cross-field equations may be off by in-flight operations.
type Stats struct {
	State                                                    State
	Subjects, Subscriptions, QueueGroups, Workers            int
	PendingRequests, PendingMessages                         int64
	Published, Enqueued, Dropped, Discarded, Handled         uint64
	HandlerPanics                                            uint64
	Requests, RequestTimeouts, RequestCanceled, NoResponders uint64
	RequestOverloaded, Replies, LateReplies                  uint64
}

type counters struct {
	workers, pendingRequests, pendingMessages                atomic.Int64
	published, enqueued, dropped, discarded, handled         atomic.Uint64
	handlerPanics                                            atomic.Uint64
	requests, requestTimeouts, requestCanceled, noResponders atomic.Uint64
	requestOverloaded, replies, lateReplies                  atomic.Uint64
}

// Bus routes typed messages between in-process modules. Construct with New;
// the zero value is not usable.
type Bus struct {
	// Lock order: mu -> Subscription.mu. Publish/Call hold mu for reading only.
	mu      sync.RWMutex // protects state, topics, subs, and wg.Add
	opts    Options
	state   State
	topics  map[string]*topic
	subs    map[*Subscription]struct{}
	closing chan struct{}
	done    chan struct{}
	wg      sync.WaitGroup
	stats   counters
}

type topic struct {
	normal []*Subscription
	groups map[string]*queueGroup // Endpoint servers use the "" group
}

type queueGroup struct {
	members []*Subscription
	next    atomic.Uint64
}

type dispatchResult struct{ matched, accepted int }

// call is the reply rendezvous of one Endpoint.Call. Exactly one server
// receives it; state arbitrates between that server replying and the caller
// giving up, so a committed reply is never lost or counted twice.
type call struct {
	ctx   context.Context
	state atomic.Int32 // callPending -> callReplied | callAbandoned
	reply chan result  // capacity 1
}

const (
	callPending int32 = iota
	callReplied
	callAbandoned
)

type result struct {
	val any
	err error
}

func New(o Options) (*Bus, error) {
	o, err := normalize(o)
	if err != nil {
		return nil, err
	}
	return &Bus{
		opts:    o,
		state:   Running,
		topics:  make(map[string]*topic),
		subs:    make(map[*Subscription]struct{}),
		closing: make(chan struct{}),
		done:    make(chan struct{}),
	}, nil
}

func (b *Bus) Stats() Stats {
	b.mu.RLock()
	s := Stats{State: b.state, Subjects: len(b.topics), Subscriptions: len(b.subs)}
	for _, t := range b.topics {
		s.QueueGroups += len(t.groups)
	}
	b.mu.RUnlock()
	c := &b.stats
	s.Workers = int(c.workers.Load())
	s.PendingRequests = c.pendingRequests.Load()
	s.PendingMessages = c.pendingMessages.Load()
	s.Published = c.published.Load()
	s.Enqueued = c.enqueued.Load()
	s.Dropped = c.dropped.Load()
	s.Discarded = c.discarded.Load()
	s.Handled = c.handled.Load()
	s.HandlerPanics = c.handlerPanics.Load()
	s.Requests = c.requests.Load()
	s.RequestTimeouts = c.requestTimeouts.Load()
	s.RequestCanceled = c.requestCanceled.Load()
	s.NoResponders = c.noResponders.Load()
	s.RequestOverloaded = c.requestOverloaded.Load()
	s.Replies = c.replies.Load()
	s.LateReplies = c.lateReplies.Load()
	return s
}

// Done is closed once Close has completed and all workers have exited.
func (b *Bus) Done() <-chan struct{} { return b.done }

// Close stops accepting work, removes all subscriptions, discards queued
// messages, wakes waiting callers with ErrClosed, and waits for running
// handlers until ctx ends. It starts shutdown even if ctx is already done and
// may be called again to keep waiting.
func (b *Bus) Close(ctx context.Context) error {
	b.mu.Lock()
	if b.state == Running {
		b.state = Closing
		close(b.closing)
		for s := range b.subs {
			b.unsubscribeLocked(s)
		}
		go func() {
			b.wg.Wait()
			b.mu.Lock()
			b.state = Closed
			close(b.done)
			b.mu.Unlock()
		}()
	}
	b.mu.Unlock()
	select {
	case <-b.done:
		return nil
	default:
	}
	select {
	case <-b.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *Bus) publish(ctx context.Context, subject string, payload any) error {
	if subject == "" {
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
	b.dispatchRLocked(subject, delivery{payload: payload})
	b.mu.RUnlock()
	return nil
}

func (b *Bus) call(ctx context.Context, subject string, payload any) (any, error) {
	if subject == "" {
		return nil, ErrInvalidSubject
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, b.opts.RequestTimeout)
		defer cancel()
	}

	b.mu.RLock()
	if b.state != Running {
		b.mu.RUnlock()
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		b.mu.RUnlock()
		return nil, err
	}
	b.stats.requests.Add(1)
	if b.stats.pendingRequests.Add(1) > int64(b.opts.MaxPendingRequests) {
		b.stats.pendingRequests.Add(-1)
		b.mu.RUnlock()
		b.stats.requestOverloaded.Add(1)
		return nil, ErrOverloaded
	}
	defer b.stats.pendingRequests.Add(-1)
	c := &call{ctx: ctx, reply: make(chan result, 1)}
	r := b.dispatchRLocked(subject, delivery{payload: payload, call: c})
	b.mu.RUnlock()

	switch {
	case r.matched == 0:
		b.stats.noResponders.Add(1)
		return nil, ErrNoResponders
	case r.accepted == 0:
		b.stats.requestOverloaded.Add(1)
		return nil, ErrOverloaded
	}

	select {
	case res := <-c.reply:
		return res.val, res.err
	case <-ctx.Done():
	case <-b.closing:
	}
	if !c.state.CompareAndSwap(callPending, callAbandoned) {
		// The server committed a reply first; it is being sent right now.
		res := <-c.reply
		return res.val, res.err
	}
	if err := ctx.Err(); err != nil {
		if err == context.DeadlineExceeded {
			b.stats.requestTimeouts.Add(1)
		} else {
			b.stats.requestCanceled.Add(1)
		}
		return nil, err
	}
	return nil, ErrClosed
}

// reply hands the server's result to the caller unless the caller already gave up.
func (b *Bus) reply(c *call, r result) {
	if !c.state.CompareAndSwap(callPending, callReplied) {
		b.stats.lateReplies.Add(1)
		return
	}
	c.reply <- r
	b.stats.replies.Add(1)
}

func (b *Bus) dispatchRLocked(subject string, d delivery) (r dispatchResult) {
	t := b.topics[subject]
	if t == nil {
		return
	}
	for _, s := range t.normal {
		r.matched++
		if b.enqueue(s, d) {
			r.accepted++
		} else {
			b.stats.dropped.Add(1)
		}
	}
	for _, g := range t.groups {
		n := len(g.members)
		if n == 0 {
			continue
		}
		r.matched++
		start := int((g.next.Add(1) - 1) % uint64(n))
		ok := false
		for i := 0; i < n; i++ {
			if b.enqueue(g.members[(start+i)%n], d) {
				ok = true
				r.accepted++
				break
			}
		}
		if !ok {
			b.stats.dropped.Add(1)
		}
	}
	return
}
