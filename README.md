# msgbus

**English** | [简体中文](README.zh.md)

A small, strongly typed, fully asynchronous in-process message bus for Go. It uses only the standard library and is meant for decoupling modules inside one process (a modular monolith).

- **`Publish` returns immediately.** It never waits for a handler.
- **Three modes, fixed per subject.** A subject is a broadcast `Topic`, a work `Queue` or a request/response `Endpoint`, never more than one.
- **Subscribers never block each other.** Each one has its own queue and its own goroutine.
- **Topics never block each other.** Each topic has its own lock. There is no global state on the publish path.
- **Optional queue length.** `maxLen = 0` means unlimited and nothing is dropped. `maxLen > 0` drops new messages once that many are waiting (an `Endpoint` returns `ErrOverloaded` instead).
- **Type-safe.** Payload types are bound at declaration time and checked by the compiler.
- **No allocations per message** for `Topic` and `Queue` in steady state.
- **Not durable.** Everything is in memory and is lost when the process exits.

## Install

Requires Go 1.22 or later.

```bash
go get github.com/shenqil/msgbus
```

## Quick start

```go
package main

import (
	"context"
	"fmt"
	"sync"

	"github.com/shenqil/msgbus"
)

type OrderCreated struct{ ID int64 }

// Declare once, typically in a shared contracts package.
var Orders = msgbus.NewTopic[OrderCreated]("event.order.created.v1", 0)

func main() {
	var wg sync.WaitGroup
	wg.Add(1)

	sub, err := Orders.Subscribe(func(ctx context.Context, e OrderCreated) {
		defer wg.Done()
		fmt.Println("order", e.ID)
	})
	if err != nil {
		panic(err)
	}
	defer sub.Unsubscribe()

	_ = Orders.Publish(OrderCreated{ID: 1}) // returns immediately
	wg.Wait()
}
```

A complete example with both modes is in [example/main.go](example/main.go).

## Concepts

The bus is a process-wide singleton. There is no `Bus` object to construct or inject, and no `Close`. Declare a subject once, then call methods on the returned handle from anywhere.

| | Topic (broadcast) | Queue (work queue) | Endpoint (request/response) |
| --- | --- | --- | --- |
| Declare | `NewTopic[T](subject, maxLen)` | `NewQueue[T](subject, maxLen)` | `NewEndpoint[Req, Resp](subject, maxLen)` |
| Send | `Publish(v)` | `Publish(v)` | `Call(ctx, req)` / `CallAsync(ctx, req)` |
| Receive | `Subscribe(h)` | `Subscribe(h)` | `Serve(h)`, `h` returns `(Resp, error)` |
| Who handles a message | Every subscriber | Exactly one consumer | Exactly one server |
| Where messages wait | In each subscriber's own queue | In one shared queue | In one shared queue |
| Concurrency | One message at a time per subscriber | One per consumer | One per server |
| `maxLen` applies to | Each subscriber separately | The whole queue | The whole queue |
| Nobody to handle it | Discarded | Discarded | The caller gets an error at once |

Declaring the same subject again with the same mode, payload type and `maxLen` returns the same topic. Any mismatch panics at start-up, so conflicts surface immediately instead of at run time.

## Usage

### Declare

Put declarations in a package that every module can import.

```go
var OrderCreated = msgbus.NewTopic[OrderCreatedEvent]("event.order.created.v1", 0)
var SendEmail    = msgbus.NewQueue[SendEmailTask]("task.email.send.v1", 1000)
```

A subject is dot-separated ASCII tokens made of `[A-Za-z0-9_-]`, up to 255 bytes, with no wildcards. A zero-value `Topic` or `Queue` returns `ErrInvalidSubject` from every method.

### Broadcast

```go
sub, err := OrderCreated.Subscribe(func(ctx context.Context, e OrderCreatedEvent) {
	log.Printf("order=%d", e.OrderID)
})
if err != nil {
	return err
}
defer sub.Unsubscribe()

_ = OrderCreated.Publish(OrderCreatedEvent{OrderID: 10001, UserID: 1001})
```

Every subscriber receives every message published after it subscribed, one at a time and in publish order. Late subscribers get no history.

Suppose subscriber A handles 100 messages per second, B handles 50 and C handles 20, and 50 messages are published in one second. A finishes after half a second, B finishes just in time, and C keeps working through its own backlog for another second and a half. The backlog lives only in C's queue, so A and B are unaffected. If `maxLen` is set, C drops its own new messages once its queue is full, while A and B still receive everything.

### Queue

```go
for i := 0; i < 4; i++ {
	_, err := SendEmail.Subscribe(func(ctx context.Context, t SendEmailTask) {
		send(t)
	})
	if err != nil {
		return err
	}
}

_ = SendEmail.Publish(SendEmailTask{To: "a@example.com"})
```

Each message goes to a random idle consumer. If every consumer is busy, the message waits in the queue and the first consumer to become idle takes it, oldest first. The number of consumers is the concurrency.

### Request/response (Endpoint)

```go
var UserGet = msgbus.NewEndpoint[GetReq, GetResp]("rpc.user.get.v1", 1000)

sub, err := UserGet.Serve(func(ctx context.Context, r GetReq) (GetResp, error) {
	return GetResp{Name: lookup(r.ID)}, nil
})
if err != nil {
	return err
}
defer sub.Unsubscribe()

ctx, cancel := context.WithTimeout(ctx, time.Second)
defer cancel()

resp, err := UserGet.Call(ctx, GetReq{ID: 1})   // waits for the answer
reply := UserGet.CallAsync(ctx, GetReq{ID: 2})  // returns at once
resp, err = reply.Wait(ctx)                      // or <-reply.Done(), reply.Result()
```

Requests are scheduled like a Queue: a random idle server takes the request, or it waits for the first server to become idle. Each `Serve` call adds one unit of concurrency. Unlike a Queue, a request that cannot be served never disappears silently:

| Situation | The caller gets |
| --- | --- |
| No server registered | `ErrNoResponders` |
| All servers busy and `maxLen` requests already waiting | `ErrOverloaded` |
| The last server leaves while requests wait | `ErrNoResponders` |
| The handler panics | `ErrHandlerPanic` |
| The handler returns an error | That error, unchanged (`errors.Is` works), and a zero `Resp` |
| `ctx` ends | `ctx.Err()` |

- The handler's `ctx` carries the caller's values and deadline, and is also canceled when the server unsubscribes.
- `Reply.Wait(ctx)` only stops that wait. The call keeps going and the reply can be read again. If the result and `ctx.Done` are ready together, the result wins.
- A request whose `ctx` ended while it was waiting is not executed. `Reply.Done()` does not close on its own when `ctx` expires, so bound the wait with `Call` or `Wait(ctx)`.
- Delivery is at most once. If the caller gives up, the server may still have run the request.
- There is no default timeout. Do not call an Endpoint from a cycle of handlers while all servers may be busy; that deadlocks until `ctx` ends.

### Queue length

`maxLen` is the second argument of `NewTopic`, `NewQueue` and `NewEndpoint`.

- `0`: unlimited. Nothing is dropped. Memory grows if consumers fall behind.
- `N > 0`: at most `N` messages wait. Further messages are dropped and counted in `Stats().Dropped`. `Publish` still returns `nil` and never blocks. For an Endpoint, the extra call fails at once with `ErrOverloaded`.

The limit counts waiting messages only, not the one being handled. An idle consumer always accepts a message, so `maxLen` limits only messages that have to wait.

### Unsubscribe

```go
sub.Unsubscribe() // idempotent, does not wait
<-sub.Done()      // wait until the worker has exited, if you need to
```

`Unsubscribe` discards that subscriber's waiting messages and cancels the `ctx` passed to its handler. A handler may unsubscribe itself, but it must not wait on its own `Done()`.

When the last consumer of a queue leaves, messages still waiting in the queue are discarded. If a consumer leaves after a message was assigned to it but before it started, the message is handed to another consumer.

### Panics and monitoring

```go
msgbus.SetOnPanic(func(p msgbus.PanicInfo) {
	log.Printf("panic subject=%s err=%v\n%s", p.Subject, p.Value, p.Stack)
})

for _, st := range msgbus.Stats() { // or OrderCreated.Stats()
	log.Printf("%s kind=%s lags=%v pending=%d dropped=%d",
		st.Subject, st.Kind, st.Lags, st.Pending, st.Dropped)
}
```

A handler panic is recovered, counted, and reported to the hook. The worker then continues with the next message.

`Stats` reports per-topic counters (`Published`, `Handled`, `Dropped`, `Discarded`, `HandlerPanics`). For a Topic it also reports `Subscribers` and `Lags` (messages waiting per subscriber). For a Queue or Endpoint it reports `Members`, `Idle` and `Pending`. With `maxLen = 0`, watch `Lags` and `Pending`: steady growth means a handler is stuck or consumers cannot keep up.

## Delivery guarantees

| | |
| --- | --- |
| Delivery | At most once. There are no acknowledgements and no retries. |
| `Publish` returning `nil` | The message was accepted. It does not mean it was queued or processed. |
| Ordering | Each subscriber (or consumer) handles its messages in publish order. There is no ordering across subscribers, and completion order across queue consumers is not guaranteed. |
| No subscribers | The message is discarded and counted in `Discarded`. Nothing is buffered or replayed. |
| Process exit | Everything not yet handled is lost. |

Payloads are passed by value. Slices, maps and pointers inside a payload are shared, not copied, so treat them as read-only after `Publish`.

## Performance

Apple M4, `go test -run '^$' -bench=. -benchmem .`

| Benchmark | Scenario | Time | Allocations |
| --- | --- | ---: | ---: |
| `BenchmarkPublish` | One broadcast subscriber, includes handling | 56.6 ns/op | 0 allocs/op |
| `BenchmarkPublishFanout8` | Eight broadcast subscribers, 4 KB payload | 871 ns/op | 0 allocs/op |
| `BenchmarkQueuePublish` | Queue with four consumers | 166 ns/op | 0 allocs/op |
| `BenchmarkCall` | Endpoint, one server, `Call` round trip | 635 ns/op | 7 allocs/op |

The small `B/op` shown by the benchmarks is the amortized growth of the queue buffers. There is no per-message allocation.

Publishers on different topics do not contend with each other. Publishers on the same topic share that topic's lock.

## Trade-offs

- **A broadcast message is stored once per subscriber.** The value is copied into each subscriber's queue. Reference fields are still shared. Memory use grows with the number of subscribers, and with `maxLen > 0` it is bounded by subscribers × `maxLen`.
- **`Publish` wakes idle broadcast subscribers on the caller's goroutine.** The cost grows with the number of idle subscribers: roughly 1 µs for 8 and about 10 µs for 256 on the machine above. Queues wake at most one consumer per message.
- **No upper bound by default.** With `maxLen = 0`, a stuck handler makes its backlog grow without limit.
- **An Endpoint call allocates.** About 7 allocations per call (the request, its reply channel, and the handler context). `Topic` and `Queue` do not.
- **No durability, wildcards, streaming responses, or cross-process delivery.** For events that must not be lost, use a transactional outbox with an external message broker.

## Development

```bash
go vet ./...
go test -race ./...
go run ./example
go test -run '^$' -bench=. -benchmem .
```

## Project layout

```text
msgbus/
├── topic.go         # Topic[T]: broadcast, one queue per subscriber, stats
├── queue.go         # Queue[T]: random idle assignment and the shared queue
├── endpoint.go      # Endpoint[Req, Resp]: request/response on top of the queue
├── ring.go          # growable, shrinking ring buffer
├── subscription.go  # Subscription handle, panic hook
├── declare.go       # process-wide subject registry and validation
├── errors.go        # sentinel errors
├── topic_test.go    # unit, concurrency tests and benchmarks
├── example/main.go  # runnable example
├── CONTRACT.md      # behavior contract (Chinese)
└── DESIGN.md        # design diagrams (Chinese)
```
