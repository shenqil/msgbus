# msgbus

纯 Go 进程内强类型消息总线（`github.com/shenqil/msgbus`），仅依赖标准库，面向模块化单体应用的**全异步解耦**。进程级单例，直接调用 `Publish` / `Subscribe` / `Unsubscribe`，不需要构造或注入 Bus。一个主题要么是广播（`NewTopic`），要么是队列（`NewQueue`），声明时固定，不能混用。

- **发布立即返回**：`Publish` 只把消息交给主题，不等待任何 Handler。
- **不丢消息**：队列无上限，消费慢于生产时内存增长，而不是丢弃。
- **广播按水位消费**：每个订阅者按自己的速度消费，慢订阅者不影响快订阅者；所有订阅者都消费过的消息才释放。
- **队列按空闲分配**：随机交给空闲的消费者，全忙则存起来等第一个空闲者。
- **主题完全独立**：每个主题有自己的锁和队列，互不阻塞。
- 非持久化，进程退出即丢弃，没有 RPC。

## 安装与验证

需要 Go 1.22+。

```bash
go get github.com/shenqil/msgbus
go vet ./...
go test -race ./...
go run ./example
go test -run '^$' -bench=. -benchmem .
```

## 使用

先在契约包里声明主题，业务模块之间只依赖契约包。同名 subject 若被声明成不同类型，或同时声明为广播和队列，启动阶段即 panic。

```go
type OrderCreatedEvent struct {
	OrderID int64
	UserID  int64
}

var OrderCreated = msgbus.NewTopic[OrderCreatedEvent]("event.order.created.v1")
```

### 广播（`NewTopic`）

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

每个广播订阅者收到订阅之后发布的每条消息，单个订阅者内部串行、按发布顺序执行。

例如 A 每秒处理 100 条，B 50 条，C 20 条，1 秒内发布 50 条：A 约 0.5 秒追平后空闲，B 刚好消费完，C 继续慢慢消费。日志只保留 C 还没取走的消息，C 取走后释放。

### 队列（`NewQueue`）

```go
var EmailSend = msgbus.NewQueue[SendEmailTask]("task.email.send.v1")

for i := 0; i < 4; i++ {
	_, err := EmailSend.Subscribe(func(ctx context.Context, t SendEmailTask) {
		send(t)
	})
	if err != nil {
		return err
	}
}
_ = EmailSend.Publish(SendEmailTask{To: "a@example.com"})
```

每条消息只交给 1 个消费者：随机选空闲的；全部繁忙则存入队列，由最先空闲的消费者取走。并行度等于消费者数。队列主题上没有广播，广播主题上也没有队列。

### 取消订阅与等待退出

```go
sub.Unsubscribe() // 幂等，不等待；未取走的广播积压被丢弃
<-sub.Done()      // 需要确认 Worker 已退出时再等待
```

Handler 的 `ctx` 在 `Unsubscribe` 时取消。Handler 可以取消自身订阅，但不得等待自身的 `Done()`。

### Panic 与监控

```go
msgbus.SetOnPanic(func(p msgbus.PanicInfo) {
	log.Printf("panic subject=%s err=%v\n%s", p.Subject, p.Value, p.Stack)
})

for _, st := range msgbus.Stats() { // 或 OrderCreated.Stats()
	log.Printf("%s kind=%s lags=%v pending=%d", st.Subject, st.Kind, st.Lags, st.Pending)
}
```

Handler panic 会被恢复，Worker 继续处理后续消息。因为不设上限，请监控广播的 `Lags` 和队列的 `Pending`，发现持续增长说明有 Handler 卡住或消费能力不足。

完整示例见 [example/main.go](example/main.go)，行为细节见 [CONTRACT.md](CONTRACT.md)，设计图见 [DESIGN.md](DESIGN.md)。

## 浅拷贝与只读约定

负载按值传递，不深拷贝切片、map、指针字段。调用方发布后不得原地修改，Handler 也必须视为只读。

## 压测

环境：`darwin/arm64` / Apple M4，`go test -run '^$' -bench=. -benchmem -benchtime=1s .`

| Benchmark | 场景 | 耗时 | 分配 |
| --- | --- | ---: | ---: |
| `BenchmarkPublish` | 单广播订阅，含消费完成同步 | 56.9 ns/op | 0 allocs/op |
| `BenchmarkPublishFanout8` | 8 个广播订阅，4KB 切片负载 | 859.4 ns/op | 0 allocs/op |
| `BenchmarkQueuePublish` | 4 个消费者的队列 | 168.3 ns/op | 0 allocs/op |

`B/op` 为日志缓冲区扩容的摊销值，稳态下无逐消息分配。

## 目录结构

```text
msgbus/
├── go.mod
├── topic.go         # Topic[T] 广播：每主题日志与水位、统计
├── queue.go         # Queue[T] 队列：随机空闲分配与待处理队列
├── ring.go          # 可增长/收缩的环形队列
├── subscription.go  # Subscription 句柄、Panic 钩子
├── declare.go       # 全局 subject 登记（模式与类型）与校验
├── errors.go        # 哨兵错误
├── topic_test.go    # 单测、并发测试与 Benchmark
├── example/main.go  # 可运行示例
├── CONTRACT.md      # 行为契约
└── DESIGN.md        # 设计示意图
```

## 已知取舍

不做通配符、持久化、跨进程传输、自动重试，也没有 Close：进程退出时未处理消息丢弃。关键可靠事件请使用事务 Outbox + 外部 MQ。
