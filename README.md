# msgbus

纯 Go 进程内强类型消息总线（`github.com/shenqil/msgbus`），仅依赖标准库，面向模块化单体应用的**异步快速解耦**。通过 `Topic[T]` 与 `Endpoint[Req, Resp]` 描述符在编译期绑定主题与类型，支持 **Pub/Sub**、**Queue Groups**、**RPC** 三种模式，**零序列化、事件热路径（值结构体与指针均）0 内存分配、无全局写锁争用**，非持久化 At-most-once。

## 安装与快速验证

需要 Go 1.22+。

```bash
go get github.com/shenqil/msgbus
```

本地验证与压测：

```bash
go vet ./...
go test -race ./...
go test -race -count=100 .
go run ./example
go test -run '^$' -bench=. -benchmem -benchtime=2s .
```

## 初始化与生命周期

- **显式构造 + 依赖注入**：不要把 `*msgbus.Bus` 作为全局单例；在启动层（bootstrap）用 `msgbus.New(...)` 构造后注入各业务模块。
- **先订阅，后放流量**：先注册完所有业务订阅与 RPC 服务，再启动 HTTP / 定时任务等外部入口。
- **先停流量，再关闭**：退出时先停止外部流量，再使用带超时的 `ctx` 调用 `bus.Close(ctx)`。不可在正在运行的 Handler 内同步等待 `bus.Close` 或自身 `sub.Done()`。

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/shenqil/msgbus"
)

func main() {
	// 1. 初始化（零值字段自动使用默认值）
	bus, err := msgbus.New(msgbus.Options{
		RequestTimeout: 5 * time.Second,
		OnPanic: func(p msgbus.PanicInfo) {
			log.Printf("handler panic subject=%s queue=%s err=%v\n%s", p.Subject, p.Queue, p.Value, p.Stack)
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	// 2. 退出时关闭（带超时上下文）
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := bus.Close(ctx); err != nil {
			log.Printf("bus close: %v", err)
		}
	}()

	// 3. 将 bus 注入各模块并完成订阅注册，再启动服务入口
	_ = bus
}
```

## 三种模式使用方法（类型化描述符，编译期校验）

> **模块解耦建议**：将共享的事件/RPC 结构体与描述符声明统一放在独立的契约包（如 `internal/contracts`），业务模块之间只依赖契约包与 `*msgbus.Bus`，避免循环依赖。同名 subject 若被声明成不同类型，程序启动阶段即会 panic。

### 1. Pub/Sub（广播模式）

每个订阅同一 `Topic` 的普通订阅者都会收到一份事件（一对多广播）。事件直接按值写入强类型 `chan T` 邮箱，无 `any` 接口装箱堆分配。

```go
type OrderCreatedEvent struct {
	OrderID int64
	UserID  int64
}

// 在契约包中声明一次，绑定 subject 与类型
var OrderCreated = msgbus.NewTopic[OrderCreatedEvent]("event.order.created.v1")

// 订阅事件（可注册多个订阅者，互不排斥）
sub, err := OrderCreated.Subscribe(ctx, bus, func(ctx context.Context, evt OrderCreatedEvent) {
	log.Printf("notify order=%d user=%d", evt.OrderID, evt.UserID)
})
if err != nil {
	return err
}
defer sub.Unsubscribe() // 模块停止时取消；如需等待退出可等待 <-sub.Done()

// 发布事件（零序列化、值结构体与指针均热路径 0 分配）
err = OrderCreated.Publish(ctx, bus, OrderCreatedEvent{
	OrderID: 10001,
	UserID:  1001,
})
```

### 2. Queue Group（队列组负载均衡模式）

同一个 `(Topic, queue)` 组内有多个订阅者时，每条事件通过原子轮询（跳过满载成员）投递给组内**其中一个**订阅者；不同 `queue` 组之间互不排斥。

> 单订阅内部按入队顺序串行执行；需要并发消费时，对同一 `(Topic, queue)` 调用多次 `QueueSubscribe` 即可。

```go
type SendEmailTask struct {
	To      string
	Subject string
}

var EmailSend = msgbus.NewTopic[SendEmailTask]("task.email.send.v1")

// 启动 4 个同组 worker 并发消费任务
for i := 0; i < 4; i++ {
	_, err := EmailSend.QueueSubscribe(ctx, bus, "email-workers",
		func(ctx context.Context, task SendEmailTask) {
			log.Printf("send email to=%s", task.To)
		})
	if err != nil {
		return err
	}
}

// 发布任务（每条任务仅被 email-workers 组内的 1 个 worker 处理）
err := EmailSend.Publish(ctx, bus, SendEmailTask{To: "a@example.com", Subject: "welcome"})
```

### 3. Endpoint RPC（强类型进程内调用）

用于模块间点对点请求调用。同一 `Endpoint` 的所有 `Serve` 实例自动组成负载均衡组（优先路由至空闲实例以避免慢调用队头阻塞）；某实例退订时队列中未执行请求会自动故障转移至同组其他实例或立即快速失败（不挂起等超时）；**业务 `error` 原样透传**（支持 `errors.Is` / `errors.As`），**调用方 `ctx` 的值、超时与取消会透传给服务端**，服务端 panic 时调用方立即收到 `ErrHandlerPanic`。

```go
type UserGetReq struct{ ID int64 }
type UserGetResp struct {
	ID   int64
	Name string
}

var (
	UserGet         = msgbus.NewEndpoint[UserGetReq, UserGetResp]("rpc.user.get.v1")
	ErrUserNotFound = errors.New("user not found")
)

// 服务端注册
_, err := UserGet.Serve(ctx, bus, func(ctx context.Context, req UserGetReq) (UserGetResp, error) {
	if req.ID <= 0 {
		return UserGetResp{}, ErrUserNotFound
	}
	return UserGetResp{ID: req.ID, Name: fmt.Sprintf("user-%d", req.ID)}, nil
})
if err != nil {
	return err
}

// 调用方发起请求（未设置 ctx Deadline 时默认使用 Options.RequestTimeout）
user, err := UserGet.Call(ctx, bus, UserGetReq{ID: 1001})
if err != nil {
	return err
}
log.Printf("user: %+v", user)
```

完整可运行示例见 [example/main.go](example/main.go)。

## 三种模式是否都是异步的？

| 模式 | 调用方是否阻塞 | 底层投递与消费 | Handler Context |
|---|---|---|---|
| **Pub/Sub** | **否（异步）** | **异步** | 跟随订阅生命周期（`Unsubscribe` / `Close` 时取消） |
| **Queue Group** | **否（异步）** | **异步** | 跟随订阅生命周期（`Unsubscribe` / `Close` 时取消） |
| **Endpoint RPC** | **是（同步等待回复）** | **异步** | 继承本次调用 `ctx`（透传 Value/Deadline/取消，同时联动订阅关闭） |

## 浅拷贝与只读约定

负载按值直接写入强类型泛型通道，不深拷贝引用类型字段（切片、map、指针），彻底避免进程内序列化和深拷贝开销。

因此调用方与 Handler 必须遵守**只读约定**：
- 传递含切片/map/指针字段的结构体或指针负载时，调用方在发布后**不得原地修改**其底层数据，Handler 也**必须将其视为只读**（如需修改请业务侧自行拷贝）。

## 压测结果

测试环境：`darwin/arm64` / Apple M4 / `go test -run '^$' -bench=. -benchmem -benchtime=1s .`

| Benchmark | 场景说明 | 耗时 | 内存分配 | 吞吐估算 |
|---|---|---:|---:|---:|
| `BenchmarkPublish` | `Topic.Publish` 指针负载单订阅（含消费完成同步） | `232.4 ns/op` | **`0 B/op`, `0 allocs/op`** | ~430 万次/秒 |
| `BenchmarkPublishValue` | `Topic.Publish` 值结构体负载单订阅（含消费完成同步） | `233.4 ns/op` | **`0 B/op`, `0 allocs/op`** | ~428 万次/秒 |
| `BenchmarkPublishFanout4KB` | `Topic.Publish` 8 订阅广播（含 4KB 切片字段） | `2487 ns/op` | **`0 B/op`, `0 allocs/op`** | ~40.2 万次广播/秒（~322 万次投递/秒） |
| `BenchmarkQueuePublish` | `Topic.QueueSubscribe` 4 worker | `292.4 ns/op` | **`0 B/op`, `0 allocs/op`** | ~342 万次/秒 |
| `BenchmarkCall` | `Endpoint.Call` 单协程 1 对 1 | `1144 ns/op` | `1056 B/op`, `15 allocs/op` | ~87.4 万次/秒 |
| `BenchmarkCallParallel` | `Endpoint.Call` 多协程并发，4 worker | `887.5 ns/op` | `1056 B/op`, `15 allocs/op` | ~113 万次/秒 |

## 默认限制

| 选项 | 默认值 |
|---|---:|
| MaxPendingMessages | 256（单订阅待执行 + 执行中上限） |
| MaxSubscriptions | 1024（未退出 Worker 上限） |
| MaxPendingRequests | 4096（在途 `Endpoint.Call` 上限） |
| RequestTimeout | 5 秒（调用方未设置 Deadline 时的默认超时） |
| OnPanic | nil（可选，`func(PanicInfo)`，在锁外回调，自带恢复边界） |

0 使用默认值，负数无效。详见 [CONTRACT.md](CONTRACT.md)。

## 目录结构

```text
msgbus/
├── go.mod
├── bus.go           # Bus、Options、PanicInfo、Stats 与生命周期控制
├── subscription.go  # Subscription 公共句柄、Context 联动与 Panic 隔离
├── declare.go       # 全局 Subject/类型登记与校验
├── topic.go         # Topic[T] 描述符与强类型无装箱广播/队列组路由
├── endpoint.go      # Endpoint[Req, Resp] 描述符、空闲优先负载均衡与退订故障转移
├── errors.go        # 哨兵错误定义
├── bus_test.go      # 完整单测、并发测试与 Benchmark
├── example/main.go  # 可运行的模块化单体调用示例
├── CONTRACT.md      # 行为契约与边界
└── README.md
```

## 已知取舍

面向纯进程内模块化单体场景，追求编译期类型安全、低延迟、零序列化与简洁实现。未实现通配符、Drain、持久化、跨进程传输或自动重试；关键可靠事件请使用独立持久化设施（如事务 Outbox + 外部 MQ）。
