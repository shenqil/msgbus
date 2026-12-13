package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/shenqil/msgbus"
)

// Contract declarations (in a real modular monolith, put these in a shared contracts package).
var (
	// The last argument is the queue limit: 0 = unlimited, N = drop new messages once N are waiting.
	OrderCreated = msgbus.NewTopic[OrderCreatedEvent]("event.order.created.v1", 0)
	EmailSend    = msgbus.NewQueue[SendEmailTask]("task.email.send.v1", 1000)
	UserGet      = msgbus.NewEndpoint[UserGetReq, UserGetResp]("rpc.user.get.v1", 100)
)

type UserGetReq struct{ ID int64 }

type UserGetResp struct{ Name string }

type OrderCreatedEvent struct {
	OrderID int64
	UserID  int64
}

type SendEmailTask struct {
	To string
}

func main() {
	msgbus.SetOnPanic(func(p msgbus.PanicInfo) {
		log.Printf("panic subject=%s err=%v\n%s", p.Subject, p.Value, p.Stack)
	})

	var wg sync.WaitGroup

	// Broadcast: every subscriber gets every event, each at its own pace.
	wg.Add(2 * 3)
	for _, name := range []string{"billing", "audit"} {
		sub, err := OrderCreated.Subscribe(func(_ context.Context, e OrderCreatedEvent) {
			defer wg.Done()
			fmt.Printf("[%s] order=%d user=%d\n", name, e.OrderID, e.UserID)
		})
		if err != nil {
			log.Fatal(err)
		}
		defer sub.Unsubscribe()
	}

	// Queue: each task is handled by exactly one worker (a random idle one).
	wg.Add(3)
	for i := 1; i <= 2; i++ {
		sub, err := EmailSend.Subscribe(func(_ context.Context, task SendEmailTask) {
			defer wg.Done()
			time.Sleep(10 * time.Millisecond)
			fmt.Printf("[worker-%d] send mail to %s\n", i, task.To)
		})
		if err != nil {
			log.Fatal(err)
		}
		defer sub.Unsubscribe()
	}

	// Endpoint: request/response. Call waits for the answer, bounded by ctx.
	userSub, err := UserGet.Serve(func(_ context.Context, r UserGetReq) (UserGetResp, error) {
		return UserGetResp{Name: fmt.Sprintf("user-%d", r.ID)}, nil
	})
	if err != nil {
		log.Fatal(err)
	}
	defer userSub.Unsubscribe()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	user, err := UserGet.Call(ctx, UserGetReq{ID: 1001})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("[rpc] %+v\n", user)

	// Publish returns immediately; nothing below waits for a handler.
	for i := int64(1); i <= 3; i++ {
		_ = OrderCreated.Publish(OrderCreatedEvent{OrderID: 10000 + i, UserID: 1001})
		_ = EmailSend.Publish(SendEmailTask{To: fmt.Sprintf("user%d@example.com", i)})
	}

	wg.Wait()
	for _, st := range msgbus.Stats() {
		fmt.Printf("stats: %+v\n", st)
	}
}
