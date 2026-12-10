package msgbus

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
)

// Endpoint is a typed in-process RPC. Declare it once and share it with
// servers and callers:
//
//	var UserGet = msgbus.NewEndpoint[UserGetReq, UserGetResp]("rpc.user.get.v1")
type Endpoint[Req, Resp any] struct{ subject string }

// NewEndpoint declares an Endpoint. It panics if subject is invalid or was
// already declared with a different kind or types.
func NewEndpoint[Req, Resp any](subject string) Endpoint[Req, Resp] {
	declare(subject, declaration{kind: "Endpoint", req: reflect.TypeFor[Req](), resp: reflect.TypeFor[Resp]()})
	return Endpoint[Req, Resp]{subject: subject}
}

// Subject returns the declared subject.
func (e Endpoint[Req, Resp]) Subject() string { return e.subject }

// Call sends req to exactly one server (round-robin, preferring idle servers
// before queuing on busy non-full ones) and waits for its answer, ctx
// cancellation, or Bus close. Without a ctx deadline Options.RequestTimeout
// applies. Errors returned by the server are passed through unchanged, so
// errors.Is/As work across modules.
func (e Endpoint[Req, Resp]) Call(ctx context.Context, b *Bus, req Req) (Resp, error) {
	var zero Resp
	if e.subject == "" {
		return zero, ErrInvalidSubject
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, b.opts.RequestTimeout)
		defer cancel()
	}

	b.mu.RLock()
	if b.state != Running {
		b.mu.RUnlock()
		return zero, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		b.mu.RUnlock()
		return zero, err
	}
	b.stats.requests.Add(1)
	if !b.tryAcquireRequest() {
		b.mu.RUnlock()
		b.stats.requestOverloaded.Add(1)
		return zero, ErrOverloaded
	}
	defer b.stats.pendingRequests.Add(-1)

	er, _ := b.endpoints[e.subject].(*endpointRoute[Req, Resp])
	if er == nil || len(er.members) == 0 {
		b.mu.RUnlock()
		b.stats.noResponders.Add(1)
		return zero, ErrNoResponders
	}
	c := &rpcCall[Resp]{ctx: ctx, reply: make(chan rpcResult[Resp], 1)}
	ok := er.dispatch(b, rpcDelivery[Req, Resp]{req: req, call: c}, false)
	b.mu.RUnlock()

	if !ok {
		b.stats.requestOverloaded.Add(1)
		return zero, ErrOverloaded
	}

	select {
	case res := <-c.reply:
		return res.val, res.err
	case <-ctx.Done():
	case <-b.closing:
	}
	if !c.state.CompareAndSwap(callPending, callAbandoned) {
		// A server reply or unsubscribe abort was committed first; read it.
		res := <-c.reply
		return res.val, res.err
	}
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			b.stats.requestTimeouts.Add(1)
		} else {
			b.stats.requestCanceled.Add(1)
		}
		return zero, err
	}
	return zero, ErrClosed
}

// Serve registers a server. All servers of an Endpoint form one load-balanced
// group; call Serve several times to handle calls concurrently. The handler
// context carries the caller's values and deadline and is canceled when the
// caller gives up, the subscription ends, or the Bus closes. A panic in h is
// reported to the caller as ErrHandlerPanic.
func (e Endpoint[Req, Resp]) Serve(ctx context.Context, b *Bus, h func(context.Context, Req) (Resp, error)) (*Subscription, error) {
	if e.subject == "" {
		return nil, ErrInvalidSubject
	}
	if h == nil {
		return nil, ErrInvalidHandler
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.canSubscribeLocked(ctx); err != nil {
		return nil, err
	}

	es := &endpointSub[Req, Resp]{
		handler: h,
		mailbox: make(chan rpcDelivery[Req, Resp], b.opts.MaxPendingMessages),
	}
	er, _ := b.endpoints[e.subject].(*endpointRoute[Req, Resp])
	if er == nil {
		er = &endpointRoute[Req, Resp]{}
		b.endpoints[e.subject] = er
	}
	er.members = append(er.members, es)

	subject := e.subject
	b.registerSubLocked(&es.Subscription, subject, "", func() {
		if cur, _ := b.endpoints[subject].(*endpointRoute[Req, Resp]); cur != nil {
			if cur.members = removeSub(cur.members, es); len(cur.members) == 0 {
				delete(b.endpoints, subject)
			}
		}
		var drained []rpcDelivery[Req, Resp]
		es.mu.Lock()
		if es.active {
			es.active = false
			es.cancel()
			close(es.mailbox)
			for d := range es.mailbox {
				es.count--
				drained = append(drained, d)
			}
		}
		es.mu.Unlock()
		for _, d := range drained {
			discardOrTransferCallLocked(b, subject, d)
		}
	})
	go es.run()
	return &es.Subscription, nil
}

type endpointRoute[Req, Resp any] struct {
	members []*endpointSub[Req, Resp]
	next    atomic.Uint64
}

type endpointSub[Req, Resp any] struct {
	Subscription
	handler func(context.Context, Req) (Resp, error)
	mailbox chan rpcDelivery[Req, Resp]
}

type rpcDelivery[Req, Resp any] struct {
	req  Req
	call *rpcCall[Resp]
}

type rpcResult[Resp any] struct {
	val Resp
	err error
}

// rpcCall is the reply rendezvous of one Endpoint.Call. state arbitrates
// between the server replying, unsubscribe aborting, and the caller giving up.
type rpcCall[Resp any] struct {
	ctx   context.Context
	state atomic.Int32 // callPending -> callReplied | callAbandoned | callAborted
	reply chan rpcResult[Resp]
}

const (
	callPending int32 = iota
	callReplied
	callAbandoned
	callAborted
)

func (c *rpcCall[Resp]) sendReply(b *Bus, res rpcResult[Resp]) {
	if !c.state.CompareAndSwap(callPending, callReplied) {
		b.stats.lateReplies.Add(1)
		return
	}
	b.stats.replies.Add(1)
	c.reply <- res
}

func (c *rpcCall[Resp]) abort(err error, counter *atomic.Uint64) {
	if !c.state.CompareAndSwap(callPending, callAborted) {
		return
	}
	if counter != nil {
		counter.Add(1)
	}
	c.reply <- rpcResult[Resp]{err: err}
}

// discardOrTransferCallLocked moves a queued call from an unsubscribing server
// to a sibling server without re-counting Enqueued/Discarded; if no sibling can
// take it, stats are finalized before waking the caller on c.reply.
func discardOrTransferCallLocked[Req, Resp any](b *Bus, subject string, d rpcDelivery[Req, Resp]) {
	if d.call.ctx.Err() != nil || d.call.state.Load() != callPending {
		b.stats.pendingMessages.Add(-1)
		b.stats.discarded.Add(1)
		return
	}
	if b.state != Running {
		b.stats.pendingMessages.Add(-1)
		b.stats.discarded.Add(1)
		d.call.abort(ErrClosed, nil)
		return
	}
	er, _ := b.endpoints[subject].(*endpointRoute[Req, Resp])
	if er == nil || len(er.members) == 0 {
		b.stats.pendingMessages.Add(-1)
		b.stats.discarded.Add(1)
		d.call.abort(ErrNoResponders, &b.stats.noResponders)
		return
	}
	if er.dispatch(b, d, true) {
		return
	}
	b.stats.pendingMessages.Add(-1)
	b.stats.discarded.Add(1)
	d.call.abort(ErrOverloaded, &b.stats.requestOverloaded)
}

func (er *endpointRoute[Req, Resp]) dispatch(b *Bus, d rpcDelivery[Req, Resp], transfer bool) bool {
	n := len(er.members)
	start := int((er.next.Add(1) - 1) % uint64(n))
	if n > 1 && b.opts.MaxPendingMessages > 1 {
		// Pass 1: prefer an idle server to avoid head-of-line blocking behind a slow call.
		for i := 0; i < n; i++ {
			if er.members[(start+i)%n].enqueue(b, d, true, transfer) {
				return true
			}
		}
	}
	// Pass 2: queue on the first non-full server in round-robin order.
	for i := 0; i < n; i++ {
		if er.members[(start+i)%n].enqueue(b, d, false, transfer) {
			return true
		}
	}
	return false
}

func (es *endpointSub[Req, Resp]) enqueue(b *Bus, d rpcDelivery[Req, Resp], idleOnly, transfer bool) bool {
	es.mu.Lock()
	limit := b.opts.MaxPendingMessages
	if idleOnly {
		limit = 1
	}
	if !es.active || es.count >= limit {
		es.mu.Unlock()
		return false
	}
	es.count++
	if !transfer {
		b.stats.pendingMessages.Add(1)
		b.stats.enqueued.Add(1)
	}
	es.mailbox <- d
	es.mu.Unlock()
	return true
}

func (es *endpointSub[Req, Resp]) run() {
	b := es.bus
	defer b.finishWorker(&es.Subscription)
	for d := range es.mailbox {
		es.mu.Lock()
		inactive := !es.active
		abandoned := d.call.ctx.Err() != nil || d.call.state.Load() != callPending
		skip := inactive || abandoned
		if skip {
			es.count--
		}
		es.mu.Unlock()
		if skip {
			if inactive && !abandoned {
				b.mu.RLock()
				discardOrTransferCallLocked(b, es.subject, d)
				b.mu.RUnlock()
			} else {
				b.stats.pendingMessages.Add(-1)
				b.stats.discarded.Add(1)
			}
			continue
		}
		es.invoke(d)
	}
}

func (es *endpointSub[Req, Resp]) invoke(d rpcDelivery[Req, Resp]) {
	b := es.bus
	ctx, release := callContext(es.ctx, d.call.ctx)
	val, p, err := es.execute(ctx, d.req)
	release()
	// Release slot and update counters before sendReply so that when Call
	// returns via <-c.reply, subsequent calls and Stats() observe them.
	// Safe because d was already dequeued: len(mailbox) == count-1 < cap(mailbox).
	es.mu.Lock()
	es.count--
	es.mu.Unlock()
	b.stats.pendingMessages.Add(-1)
	b.stats.handled.Add(1)
	if p != nil {
		b.stats.handlerPanics.Add(1)
	}
	d.call.sendReply(b, rpcResult[Resp]{val: val, err: err}) // before OnPanic: callers fail fast
	if p != nil {
		b.invokeOnPanic(p)
	}
}

func (es *endpointSub[Req, Resp]) execute(ctx context.Context, req Req) (val Resp, p *PanicInfo, err error) {
	defer func() {
		if r := recover(); r != nil {
			var zero Resp
			p = es.bus.newPanicInfo(es.subject, "", r)
			val, err = zero, fmt.Errorf("%w: %v", ErrHandlerPanic, r)
		}
	}()
	val, err = es.handler(ctx, req)
	if err != nil {
		var zero Resp
		val = zero
	}
	return
}
