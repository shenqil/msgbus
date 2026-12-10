// Package messagebus defines the portable, non-durable message bus contract.
package messagebus

import (
	"context"
	"errors"
)

type Publisher interface {
	Publish(context.Context, *Message) error
}
type Subscriber interface {
	Subscribe(context.Context, string, Handler) (Subscription, error)
	QueueSubscribe(context.Context, string, string, Handler) (Subscription, error)
}
type Requester interface {
	Request(context.Context, *Message) (*Message, error)
}
type Bus interface {
	Publisher
	Subscriber
	Requester
	Close(context.Context) error
}
type Handler func(context.Context, *Message)
type Subscription interface {
	Subject() string
	Queue() string
	Unsubscribe() error
	Done() <-chan struct{}
}

var (
	ErrClosed          = errors.New("messagebus: closed")
	ErrNoResponders    = errors.New("messagebus: no responders")
	ErrOverloaded      = errors.New("messagebus: resource limit reached")
	ErrInvalidSubject  = errors.New("messagebus: invalid subject")
	ErrInvalidQueue    = errors.New("messagebus: invalid queue")
	ErrInvalidMessage  = errors.New("messagebus: invalid message")
	ErrInvalidHandler  = errors.New("messagebus: invalid handler")
	ErrMessageTooLarge = errors.New("messagebus: message too large")
	ErrNoReply         = errors.New("messagebus: message has no reply subject")
)

// Respond publishes a response to the request's reply address.
func Respond(ctx context.Context, p Publisher, req *Message, data []byte) error {
	if req == nil || req.Reply == "" {
		return ErrNoReply
	}
	return p.Publish(ctx, &Message{Subject: req.Reply, Data: data})
}
