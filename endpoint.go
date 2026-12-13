package msgbus

import (
	"context"
	"fmt"
	"reflect"
	"sync/atomic"
)

// Endpoint is a typed, asynchronous request/response channel. Declare it once
// and use it from anywhere in the process:
//
//	var UserGet = msgbus.NewEndpoint[GetReq, GetResp]("rpc.user.get.v1", 1000)
//
//	UserGet.Serve(func(ctx context.Context, r GetReq) (GetResp, error) { ... })
//
//	resp, err := UserGet.Call(ctx, GetReq{ID: 1})  // waits for the answer
//	reply := UserGet.CallAsync(ctx, GetReq{ID: 1}) // returns immediately
//	resp, err = reply.Wait(ctx)
//
// An Endpoint schedules requests exactly like a Queue: a request goes to a
// random idle server, or waits in the shared queue until one becomes idle. The
// number of Serve calls is the concurrency.
//
// Unlike a Queue, a request that cannot be served is never dropped silently;
// the caller gets an error right away:
//
//   - no server is registered: ErrNoResponders
//   - every server is busy and maxLen requests are already waiting: ErrOverloaded
//   - the last server leaves while requests are waiting: ErrNoResponders
//   - the handler panics: ErrHandlerPanic
//
// A handler's error is returned to the caller unchanged (errors.Is / errors.As
// work) with a zero Resp. The handler's context carries the caller's values,
// deadline and cancellation, and is also canceled when the server unsubscribes.
//
// Delivery is at most once and there are no retries: if the caller gives up
// (its ctx ends), a server may still have run, or still run, the request.
//
// There is no default timeout. Pass a context with a deadline to Call or
// Wait if the caller must not wait forever. Do not call an Endpoint in a cycle
// (a handler calling, directly or through others, the Endpoint it serves)
// while every server may be busy; that deadlocks until ctx ends.
type Endpoint[Req, Resp any] struct {
	st *queueState[*rpcCall[Req, Resp]]
}

type rpcTypes[Req, Resp any] struct{}

// NewEndpoint declares an RPC Endpoint with a limit on waiting requests
// (0 = unlimited). Declaring the same subject again with the same mode, types
// and maxLen returns a handle to the same endpoint. It panics if subject is
// invalid, maxLen is negative, or the subject was already declared as a Topic
// or Queue, or with different types or maxLen.
func NewEndpoint[Req, Resp any](subject string, maxLen int) Endpoint[Req, Resp] {
	fresh := &queueState[*rpcCall[Req, Resp]]{
		subject: subject,
		kind:    kindEndpoint,
		maxLen:  maxLen,
		reject:  func(c *rpcCall[Req, Resp], err error) { c.fail(err) },
	}
	desc := fmt.Sprintf("%s[%v, %v]", kindEndpoint, reflect.TypeFor[Req](), reflect.TypeFor[Resp]())
	return Endpoint[Req, Resp]{st: declare(subject, kindEndpoint, reflect.TypeFor[rpcTypes[Req, Resp]](), desc, maxLen, fresh)}
}

// Subject returns the declared subject.
func (e Endpoint[Req, Resp]) Subject() string {
	if e.st == nil {
		return ""
	}
	return e.st.subject
}

// Serve registers a server. Call it several times to serve concurrently.
func (e Endpoint[Req, Resp]) Serve(h func(context.Context, Req) (Resp, error)) (*Subscription, error) {
	if e.st == nil {
		return nil, ErrInvalidSubject
	}
	if h == nil {
		return nil, ErrInvalidHandler
	}
	return e.st.subscribe(func(subCtx context.Context, c *rpcCall[Req, Resp]) { serveCall(subCtx, c, h) }), nil
}

// CallAsync sends req and returns immediately. The Reply completes when a
// server answers or the request is rejected. ctx must not be nil.
//
// A request whose ctx has ended while it was still waiting is not executed;
// it completes with ctx.Err() when a server reaches it. To bound the wait
// itself, use Reply.Wait(ctx).
func (e Endpoint[Req, Resp]) CallAsync(ctx context.Context, req Req) *Reply[Resp] {
	c := &rpcCall[Req, Resp]{req: req, ctx: ctx}
	c.done = make(chan struct{})
	switch {
	case e.st == nil:
		c.fail(ErrInvalidSubject)
	case ctx.Err() != nil:
		c.fail(ctx.Err())
	default:
		e.st.publish(c)
	}
	return &c.Reply
}

// Call sends req and waits for the answer or for ctx to end.
func (e Endpoint[Req, Resp]) Call(ctx context.Context, req Req) (Resp, error) {
	return e.CallAsync(ctx, req).Wait(ctx)
}

// Stats returns a snapshot of this endpoint. Published counts calls, Dropped
// counts ErrOverloaded rejections and Discarded counts ErrNoResponders ones.
func (e Endpoint[Req, Resp]) Stats() TopicStats {
	if e.st == nil {
		return TopicStats{}
	}
	return e.st.snapshot()
}

// Reply is the pending result of one CallAsync.
type Reply[Resp any] struct {
	done     chan struct{}
	finished atomic.Uint32
	resp     Resp
	err      error
}

// Done is closed once the reply has a result.
func (r *Reply[Resp]) Done() <-chan struct{} { return r.done }

// Result waits for the reply and returns it. On error, Resp is the zero value.
// It can be called any number of times.
func (r *Reply[Resp]) Result() (Resp, error) {
	<-r.done
	return r.resp, r.err
}

// Wait is Result, but returns ctx.Err() if ctx ends first. It only stops this
// wait: the call itself is not canceled and its Reply stays valid, so Wait or
// Result can be called again. If the result and ctx.Done are ready together,
// the result wins.
func (r *Reply[Resp]) Wait(ctx context.Context) (Resp, error) {
	select {
	case <-r.done:
	case <-ctx.Done():
		select {
		case <-r.done:
		default:
			var zero Resp
			return zero, ctx.Err()
		}
	}
	return r.resp, r.err
}

func (r *Reply[Resp]) fail(err error) {
	var zero Resp
	r.finish(zero, err)
}

// finish publishes the result. Only the first call wins; later ones (a late
// answer after the call was already rejected, say) are discarded.
func (r *Reply[Resp]) finish(resp Resp, err error) {
	if !r.finished.CompareAndSwap(0, 1) {
		return
	}
	if err != nil {
		var zero Resp
		resp = zero
	}
	r.resp, r.err = resp, err
	close(r.done)
}

// rpcCall is one request travelling through the endpoint's queue. The Reply
// handed to the caller is the embedded one, so the answer is written straight
// back to the object the caller holds.
type rpcCall[Req, Resp any] struct {
	Reply[Resp]
	req Req
	ctx context.Context // the caller's
}

func serveCall[Req, Resp any](subCtx context.Context, c *rpcCall[Req, Resp], h func(context.Context, Req) (Resp, error)) {
	if err := c.ctx.Err(); err != nil {
		c.fail(err) // the caller gave up while the request was waiting
		return
	}
	ctx, release := callContext(subCtx, c.ctx)
	defer release()
	returned := false
	defer func() {
		if !returned { // panic or runtime.Goexit; the panic itself is handled by runHandler
			c.fail(ErrHandlerPanic)
		}
	}()
	resp, err := h(ctx, c.req)
	returned = true
	c.finish(resp, err)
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
