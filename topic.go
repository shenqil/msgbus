package messagebus

import (
	"context"
	"reflect"
)

// Topic is a typed event channel. Declare it once (typically as a package-level
// var in the owning module's contract package) and share it with publishers
// and subscribers:
//
//	var OrderCreated = messagebus.NewTopic[OrderCreatedEvent]("event.order.created.v1")
//
// Payloads are passed by value through an interface; reference fields (slices,
// maps, pointers) are shared and must be treated as read-only after Publish.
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
	return b.publish(ctx, t.subject, v)
}

// Subscribe registers a broadcast handler: each subscription receives every event.
func (t Topic[T]) Subscribe(ctx context.Context, b *Bus, h func(context.Context, T)) (*Subscription, error) {
	if h == nil {
		return nil, ErrInvalidHandler
	}
	return b.subscribe(ctx, t.subject, "", false, topicHandler(h))
}

// QueueSubscribe registers a load-balanced handler: each event goes to one
// member of the (topic, queue) group. Call it several times with the same
// queue to consume concurrently.
func (t Topic[T]) QueueSubscribe(ctx context.Context, b *Bus, queue string, h func(context.Context, T)) (*Subscription, error) {
	if !validQueue(queue) {
		return nil, ErrInvalidQueue
	}
	if h == nil {
		return nil, ErrInvalidHandler
	}
	return b.subscribe(ctx, t.subject, queue, true, topicHandler(h))
}

func topicHandler[T any](h func(context.Context, T)) handlerFunc {
	return func(ctx context.Context, p any) (any, error) {
		v, _ := p.(T) // guaranteed by declare; nil interface payloads yield the zero T
		h(ctx, v)
		return nil, nil
	}
}
