package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	mb "example.com/messagebus"
	"example.com/messagebus/memory"
)

const userGet = "rpc.user.get.v1"
const orderCreated = "event.order.created.v1"

type UserGetRequest struct {
	ID int64 `json:"id"`
}
type UserGetResponse struct {
	Code string `json:"code"`
	Name string `json:"name,omitempty"`
}

// The module sees only the public bus interface.
func registerUser(ctx context.Context, b mb.Bus) (mb.Subscription, error) {
	return b.QueueSubscribe(ctx, userGet, "user-service", func(ctx context.Context, m *mb.Message) {
		var req UserGetRequest
		resp := UserGetResponse{Code: "INVALID_ARGUMENT"}
		if json.Unmarshal(m.Data, &req) == nil && req.ID > 0 {
			resp = UserGetResponse{Code: "OK", Name: fmt.Sprintf("user-%d", req.ID)}
		}
		data, e := json.Marshal(resp)
		if e != nil {
			log.Print(e)
			return
		}
		if e = mb.Respond(ctx, b, m, data); e != nil {
			log.Print(e)
		}
	})
}
func main() {
	if e := run(); e != nil {
		log.Fatal(e)
	}
}
func run() error {
	b, e := memory.New(memory.Options{})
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
	if _, e = registerUser(ctx, b); e != nil {
		return e
	}
	event := make(chan string, 1)
	if _, e = b.Subscribe(ctx, orderCreated, func(_ context.Context, m *mb.Message) { event <- string(m.Data) }); e != nil {
		return e
	}
	data, e := json.Marshal(UserGetRequest{ID: 1001})
	if e != nil {
		return e
	}
	reply, e := b.Request(ctx, &mb.Message{Subject: userGet, Data: data})
	if e != nil {
		return e
	}
	var user UserGetResponse
	if e = json.Unmarshal(reply.Data, &user); e != nil {
		return e
	}
	if user.Code != "OK" {
		return fmt.Errorf("user RPC: %s", user.Code)
	}
	fmt.Println("RPC:", user.Name)
	if e = b.Publish(ctx, &mb.Message{Subject: orderCreated, Data: []byte(`{"order_id":10001}`)}); e != nil {
		return e
	}
	select {
	case msg := <-event:
		fmt.Println("EVENT:", msg)
	case <-ctx.Done():
		return ctx.Err()
	}
	fmt.Printf("Stats: %+v\n", b.Stats())
	return nil
}
