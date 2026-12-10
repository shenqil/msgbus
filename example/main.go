package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	mb "example.com/messagebus"
)

// Contract declarations (in a real modular monolith, put these in a shared contracts/events package).
var (
	UserGet      = mb.NewEndpoint[UserGetRequest, UserGetResponse]("rpc.user.get.v1")
	OrderCreated = mb.NewTopic[OrderCreatedEvent]("event.order.created.v1")
)

var ErrUserNotFound = errors.New("user not found")

type UserGetRequest struct {
	ID int64
}

type UserGetResponse struct {
	ID   int64
	Name string
}

type OrderCreatedEvent struct {
	OrderID int64
	UserID  int64
}

func registerUserModule(ctx context.Context, b *mb.Bus) (*mb.Subscription, error) {
	return UserGet.Serve(ctx, b, func(ctx context.Context, req UserGetRequest) (UserGetResponse, error) {
		if req.ID <= 0 {
			return UserGetResponse{}, ErrUserNotFound
		}
		return UserGetResponse{ID: req.ID, Name: fmt.Sprintf("user-%d", req.ID)}, nil
	})
}

func main() {
	if e := run(); e != nil {
		log.Fatal(e)
	}
}

func run() error {
	b, e := mb.New(mb.Options{
		OnPanic: func(p mb.PanicInfo) {
			log.Printf("panic subject=%s queue=%s err=%v\n%s", p.Subject, p.Queue, p.Value, p.Stack)
		},
	})
	if e != nil {
		return e
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if e := b.Close(ctx); e != nil {
			log.Print(e)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if _, e = registerUserModule(ctx, b); e != nil {
		return e
	}

	eventCh := make(chan OrderCreatedEvent, 1)
	if _, e = OrderCreated.Subscribe(ctx, b, func(_ context.Context, evt OrderCreatedEvent) {
		eventCh <- evt
	}); e != nil {
		return e
	}

	user, e := UserGet.Call(ctx, b, UserGetRequest{ID: 1001})
	if e != nil {
		return e
	}
	fmt.Printf("RPC: %+v\n", user)

	if e = OrderCreated.Publish(ctx, b, OrderCreatedEvent{OrderID: 10001, UserID: user.ID}); e != nil {
		return e
	}

	select {
	case evt := <-eventCh:
		fmt.Printf("EVENT: %+v\n", evt)
	case <-ctx.Done():
		return ctx.Err()
	}

	fmt.Printf("Stats: %+v\n", b.Stats())
	return nil
}
