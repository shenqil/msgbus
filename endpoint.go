package messagebus

import (
	"context"
	"reflect"
)

// Endpoint is a typed in-process RPC. Declare it once and share it with
// servers and callers:
//
//	var UserGet = messagebus.NewEndpoint[UserGetReq, UserGetResp]("rpc.user.get.v1")
type Endpoint[Req, Resp any] struct{ subject string }

// NewEndpoint declares an Endpoint. It panics if subject is invalid or was
// already declared with a different kind or types.
func NewEndpoint[Req, Resp any](subject string) Endpoint[Req, Resp] {
	declare(subject, declaration{kind: "Endpoint", req: reflect.TypeFor[Req](), resp: reflect.TypeFor[Resp]()})
	return Endpoint[Req, Resp]{subject: subject}
}

// Subject returns the declared subject.
func (e Endpoint[Req, Resp]) Subject() string { return e.subject }

// Call sends req to exactly one server (round-robin, skipping busy ones) and
// waits for its answer, ctx cancellation, or Bus close. Without a ctx deadline
// Options.RequestTimeout applies. Errors returned by the server are passed
// through unchanged, so errors.Is/As work across modules.
func (e Endpoint[Req, Resp]) Call(ctx context.Context, b *Bus, req Req) (Resp, error) {
	var zero Resp
	v, err := b.call(ctx, e.subject, req)
	if err != nil {
		return zero, err
	}
	resp, _ := v.(Resp) // guaranteed by declare; a nil interface reply yields the zero Resp
	return resp, nil
}

// Serve registers a server. All servers of an Endpoint form one load-balanced
// group; call Serve several times to handle calls concurrently. The handler
// context carries the caller's values and deadline and is canceled when the
// caller gives up, the subscription ends, or the Bus closes. A panic in h is
// reported to the caller as ErrHandlerPanic.
func (e Endpoint[Req, Resp]) Serve(ctx context.Context, b *Bus, h func(context.Context, Req) (Resp, error)) (*Subscription, error) {
	if h == nil {
		return nil, ErrInvalidHandler
	}
	return b.subscribe(ctx, e.subject, "", true, func(ctx context.Context, p any) (any, error) {
		req, _ := p.(Req)
		resp, err := h(ctx, req)
		if err != nil {
			return nil, err
		}
		return resp, nil
	})
}
