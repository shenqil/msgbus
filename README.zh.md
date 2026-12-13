# msgbus

[English](README.md) | **简体中文**

一个小而强类型、全异步的 Go 进程内消息总线，仅依赖标准库，用于模块化单体应用内部的模块解耦。

- **`Publish` 立即返回**，从不等待 Handler。
- **三种模式，按主题固定**：一个主题是广播 `Topic`、队列 `Queue` 或请求/应答 `Endpoint` 之一，不能混用。
- **订阅者之间互不阻塞**：每个订阅者有自己的队列和 goroutine。
- **主题之间互不阻塞**：每个主题有自己的锁，发布路径上没有全局状态。
- **队列长度可选**：`maxLen = 0` 表示无上限、不丢消息；`maxLen > 0` 时，等待的消息达到上限后新消息直接丢弃（`Endpoint` 则让调用方得到 `ErrOverloaded`）。
- **类型安全**：负载类型在声明时绑定，由编译器检查。
- **`Topic` 和 `Queue` 稳态下每条消息零分配。**
- **非持久化**：全部在内存中，进程退出即丢失。

## 安装

需要 Go 1.22 及以上。

```bash
go get github.com/shenqil/msgbus
```

## 快速开始

```go
package main

import (
	"context"
	"fmt"
	"sync"

	"github.com/shenqil/msgbus"
)

type OrderCreated struct{ ID int64 }

// 只声明一次，通常放在共享的契约包里。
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

	_ = Orders.Publish(OrderCreated{ID: 1}) // 立即返回
	wg.Wait()
}
```

同时包含两种模式的完整示例见 [example/main.go](example/main.go)。

## 核心概念

总线是进程级单例：没有需要构造或注入的 `Bus` 对象，也没有 `Close`。每个 subject 声明一次，然后在任何地方调用返回的句柄上的方法。

| | Topic（广播） | Queue（队列） | Endpoint（请求/应答） |
| --- | --- | --- | --- |
| 声明 | `NewTopic[T](subject, maxLen)` | `NewQueue[T](subject, maxLen)` | `NewEndpoint[Req, Resp](subject, maxLen)` |
| 发送 | `Publish(v)` | `Publish(v)` | `Call(ctx, req)` / `CallAsync(ctx, req)` |
| 接收 | `Subscribe(h)` | `Subscribe(h)` | `Serve(h)`，`h` 返回 `(Resp, error)` |
| 谁处理消息 | 每个订阅者 | 恰好 1 个消费者 | 恰好 1 个服务者 |
| 消息在哪里等待 | 每个订阅者自己的队列 | 一个共享队列 | 一个共享队列 |
| 并发度 | 每个订阅者一次一条 | 每个消费者一次一条 | 每个服务者一次一条 |
| `maxLen` 的作用范围 | 每个订阅者各自计算 | 整个队列 | 整个队列 |
| 没有人处理时 | 丢弃 | 丢弃 | 调用方立刻得到错误 |

用相同的模式、负载类型和 `maxLen` 再次声明同一个 subject，返回的是同一个主题。任何不一致都会在程序启动时 panic，冲突在启动阶段暴露，而不是运行时。

## 使用方法

### 声明

把声明放在所有模块都能引用的包里。

```go
var OrderCreated = msgbus.NewTopic[OrderCreatedEvent]("event.order.created.v1", 0)
var SendEmail    = msgbus.NewQueue[SendEmailTask]("task.email.send.v1", 1000)
```

subject 由点分隔的 ASCII token 组成，字符为 `[A-Za-z0-9_-]`，最长 255 字节，不支持通配符。零值 `Topic` / `Queue` 的所有方法返回 `ErrInvalidSubject`。

### 广播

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

每个订阅者收到订阅之后发布的每条消息，一次处理一条，按发布顺序执行。后加入的订阅者没有历史消息。

例如订阅者 A 每秒处理 100 条，B 处理 50 条，C 处理 20 条，1 秒内发布 50 条：A 半秒后处理完，B 刚好处理完，C 还要再花一秒半处理自己的积压。积压只存在于 C 自己的队列里，A 和 B 不受影响。若设置了 `maxLen`，C 的队列满后只丢 C 自己的新消息，A 和 B 照常收到全部消息。

### 队列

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

每条消息交给一个随机的空闲消费者。如果所有消费者都忙，消息在队列里等待，由最先空闲的消费者按先进先出取走。消费者的数量就是并发度。

### 请求/应答（Endpoint）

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

resp, err := UserGet.Call(ctx, GetReq{ID: 1})   // 等待应答
reply := UserGet.CallAsync(ctx, GetReq{ID: 2})  // 立即返回
resp, err = reply.Wait(ctx)                      // 或 <-reply.Done()、reply.Result()
```

请求的调度与 Queue 相同：随机交给空闲的服务者，全忙则排队，等第一个空闲者取走。每调用一次 `Serve` 就多一份并发。与 Queue 不同的是，处理不了的请求不会悄悄消失：

| 情况 | 调用方得到 |
| --- | --- |
| 没有注册服务者 | `ErrNoResponders` |
| 服务者全忙且等待的请求已达 `maxLen` | `ErrOverloaded` |
| 最后一个服务者退订时还有请求在排队 | `ErrNoResponders` |
| Handler panic | `ErrHandlerPanic` |
| Handler 返回错误 | 该错误原样返回（`errors.Is` 可用），`Resp` 为零值 |
| `ctx` 结束 | `ctx.Err()` |

- Handler 的 `ctx` 带有调用方 `ctx` 的值和截止时间，服务者退订时也会被取消。
- `Reply.Wait(ctx)` 只结束这一次等待，调用本身继续进行，之后还可以再读取回复。结果与 `ctx.Done` 同时就绪时，返回结果。
- 排队期间 `ctx` 已经结束的请求不会被执行。`ctx` 到期时 `Reply.Done()` 不会自动关闭，请用 `Call` 或 `Wait(ctx)` 限定等待时间。
- 至多一次：调用方放弃之后，服务者仍可能已经执行了这个请求。
- 没有默认超时。不要在服务者可能全忙时形成 Handler 之间的调用环，否则会死锁到 `ctx` 结束。

### 队列长度

`maxLen` 是 `NewTopic`、`NewQueue` 和 `NewEndpoint` 的第二个参数。

- `0`：无上限，不丢消息。消费者跟不上时内存增长。
- `N > 0`：最多 `N` 条消息在等待，超出的消息被丢弃并计入 `Stats().Dropped`。`Publish` 仍返回 `nil`，也不会阻塞。对 Endpoint，多出来的那次调用会立刻得到 `ErrOverloaded`。

长度只统计等待中的消息，不含正在处理的那条。空闲的消费者总是会接收消息，所以 `maxLen` 只限制必须等待的消息。

### 取消订阅

```go
sub.Unsubscribe() // 幂等，不等待
<-sub.Done()      // 需要确认 Worker 已退出时再等待
```

`Unsubscribe` 会丢弃该订阅者等待中的消息，并取消传给它 Handler 的 `ctx`。Handler 可以取消自身的订阅，但不得等待自身的 `Done()`。

队列的最后一个消费者退订时，队列中仍在等待的消息被丢弃。如果某个消费者在消息已分配给它、但尚未开始处理时退订，这条消息会转交给其他消费者。

### Panic 与监控

```go
msgbus.SetOnPanic(func(p msgbus.PanicInfo) {
	log.Printf("panic subject=%s err=%v\n%s", p.Subject, p.Value, p.Stack)
})

for _, st := range msgbus.Stats() { // 或 OrderCreated.Stats()
	log.Printf("%s kind=%s lags=%v pending=%d dropped=%d",
		st.Subject, st.Kind, st.Lags, st.Pending, st.Dropped)
}
```

Handler panic 会被恢复、计数并通知钩子，随后 Worker 继续处理下一条消息。

`Stats` 返回每个主题的计数（`Published`、`Handled`、`Dropped`、`Discarded`、`HandlerPanics`）。Topic 还包含 `Subscribers` 和 `Lags`（每个订阅者等待的消息数），Queue 和 Endpoint 还包含 `Members`、`Idle` 和 `Pending`。`maxLen = 0` 时请关注 `Lags` 和 `Pending`：持续增长说明有 Handler 卡住或消费能力不足。

## 投递保证

| | |
| --- | --- |
| 投递 | 至多一次，没有确认，没有重试。 |
| `Publish` 返回 `nil` | 表示消息已被接受，不表示已入队或已处理。 |
| 顺序 | 每个订阅者（或消费者）按发布顺序处理自己的消息。不同订阅者之间不保证顺序，队列各消费者的完成顺序也不保证。 |
| 没有订阅者 | 消息被丢弃并计入 `Discarded`，不缓冲，不补发。 |
| 进程退出 | 所有未处理的消息丢失。 |

负载按值传递。负载里的切片、map、指针是共享的而不是复制的，`Publish` 之后请视为只读。

## 性能

Apple M4，`go test -run '^$' -bench=. -benchmem .`

| Benchmark | 场景 | 耗时 | 分配 |
| --- | --- | ---: | ---: |
| `BenchmarkPublish` | 单个广播订阅者，含处理 | 56.6 ns/op | 0 allocs/op |
| `BenchmarkPublishFanout8` | 8 个广播订阅者，4 KB 负载 | 871 ns/op | 0 allocs/op |
| `BenchmarkQueuePublish` | 4 个消费者的队列 | 166 ns/op | 0 allocs/op |
| `BenchmarkCall` | Endpoint，1 个服务者，一次 `Call` 往返 | 635 ns/op | 7 allocs/op |

基准里显示的少量 `B/op` 是队列缓冲区扩容的摊销值，没有逐条消息的分配。

不同主题上的发布者互不争用；同一主题上的发布者共享该主题的锁。

## 取舍

- **广播的一条消息会按订阅者数各存一份。** 值会被复制到每个订阅者的队列，引用字段仍然共享。内存随订阅者数增长；`maxLen > 0` 时上限是订阅者数 × `maxLen`。
- **`Publish` 会在调用方 goroutine 里唤醒空闲的广播订阅者。** 耗时随空闲订阅者数增长：在上述机器上，8 个约 1 µs，256 个约 10 µs。队列每条消息最多唤醒一个消费者。
- **默认没有上限。** `maxLen = 0` 时，卡死的 Handler 会让它的积压无限增长。
- **Endpoint 的每次调用都有分配。** 约 7 次（请求对象、应答通道、Handler 的 `ctx`），`Topic` 和 `Queue` 没有。
- **不支持持久化、通配符、流式响应、跨进程投递。** 不能丢的事件，请使用事务 Outbox 加外部消息中间件。

## 开发

```bash
go vet ./...
go test -race ./...
go run ./example
go test -run '^$' -bench=. -benchmem .
```

## 目录结构

```text
msgbus/
├── topic.go         # Topic[T]：广播，每个订阅者独立队列，统计
├── queue.go         # Queue[T]：随机空闲分配与共享队列
├── endpoint.go      # Endpoint[Req, Resp]：基于队列的请求/应答
├── ring.go          # 可增长、可收缩的环形缓冲区
├── subscription.go  # Subscription 句柄、Panic 钩子
├── declare.go       # 进程级 subject 登记与校验
├── errors.go        # 哨兵错误
├── topic_test.go    # 单测、并发测试与基准
├── example/main.go  # 可运行示例
├── CONTRACT.md      # 行为契约
└── DESIGN.md        # 设计示意图
```
