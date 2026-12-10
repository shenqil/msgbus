# Go Message Bus V1

纯 Go 进程内消息总线，标准库依赖，面向模块化单体应用。支持 Pub/Sub、Request/Reply、Queue Groups，非持久化 At-most-once。只实现 Memory Driver；外部驱动以后按需新增。

## 快速运行

需要 Go 1.22+（本交付在 Go 1.23.2 / Linux amd64 测试）。

```bash
go test ./...
go test -race ./...
go test -race -count=100 ./memory
go vet ./...
go run ./example
go test -run '^$' -bench=. -benchmem ./memory
```

## 目录

```text
messagebus-v1/
├── go.mod
├── bus.go                 # 公共接口、错误、Respond
├── message.go             # Message、Header、深拷贝、Subject 校验
├── memory/
│   ├── bus.go             # Bus、Stats、生命周期
│   ├── options.go         # 默认值与资源上限
│   ├── router.go          # 发布、队列组路由、消息额度校验
│   ├── subscription.go    # Mailbox、Worker、取消和 Panic 隔离
│   ├── request.go         # Pending Map、Inbox、超时与应答
│   └── bus_test.go        # 并发、容量、生命周期、Benchmark
├── bustest/contract.go    # Driver 公共行为验收
├── example/main.go        # 可运行的模块调用示例
├── CONTRACT.md            # 详细行为契约与边界
└── README.md
```

## 接入

`go.mod` 使用示例模块路径 `example.com/messagebus`。正式集成时替换 module 和所有 import 前缀为实际仓库路径（或者在业务 go.mod 中本地 replace 调试）。不要把 Memory Bus 作为全局单例；由启动层构造后注入各业务模块。

```go
b, err := memory.New(memory.Options{})
if err != nil { return err }
// 在 bootstrap 注册所有订阅后才启动 HTTP、定时任务等入口。
```

业务订阅：

```go
sub, err := bus.Subscribe(ctx, "event.order.created.v1",
    func(ctx context.Context, m *messagebus.Message) {
        // 在这里反序列化 m.Data 并处理。
    })
if err != nil { return err }
// 模块停止时：sub.Unsubscribe()；需要等退出时等待 sub.Done()。
```

发布：

```go
err := bus.Publish(ctx, &messagebus.Message{
    Subject: "event.order.created.v1",
    Data: []byte(`{"order_id":10001}`),
})
```

RPC 注册与调用：

```go
_, err := bus.QueueSubscribe(ctx, "rpc.user.get.v1", "user-service",
    func(ctx context.Context, m *messagebus.Message) {
        if err := messagebus.Respond(ctx, bus, m,
            []byte(`{"code":"OK","id":1001}`)); err != nil {
            // 记录发送错误。
        }
    })
if err != nil { return err }
resp, err := bus.Request(ctx, &messagebus.Message{
    Subject: "rpc.user.get.v1", Data: []byte(`{"id":1001}`),
})
```

示例代码省略部分应用错误处理；完整可运行版本在 `example/main.go`。业务响应协议、JSON/Protobuf 编解码由业务层决定。当前未提供泛型 RPC/JSON Helper，避免冻结业务错误协议。单个订阅按入队顺序串行执行；需要并发消费时，对同一 `(subject, queue)` 调用多次 `QueueSubscribe` 即可。

## 退出

先停止外部流量，再由启动层使用带超时的 Context 调用 `Close`。当前是快速关闭，不保证积压消息完成。不可从正在运行的 Handler 同步等待 Bus.Close 或自身 Done。

## 默认限制

| 选项 | 默认值 |
|---|---:|
| MaxMessageBytes | 1 MiB（包含计费开销） |
| MaxPendingMessages | 256（包含正在执行） |
| MaxPendingBytes | 8 MiB |
| MaxTotalPendingBytes | 128 MiB |
| MaxSubscriptions | 1024 |
| MaxPendingRequests | 4096 |
| RequestTimeout | 5 秒（调用方未设置 Deadline 时的默认超时） |
| OnPanic | nil（可选，捕获 Handler panic 时在锁外回调） |

0 使用默认值，负数无效。资源额度非进程内存硬限制。具体规则请见 CONTRACT.md。

## 已知取舍

单一互斥锁有利于正确性，但不适合直接假定为极高吞吐场景的最终优化实现。全局额度可能导致部分广播失败或 RPC 应答丢弃；默认没有回复专属预留。未实现通配符、Drain、Observer、Redis/NATS、持久化或自动重试。压测和真实负载容量规划仍需在业务环境执行。对关键可靠事件使用独立持久化设施。
