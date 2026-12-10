# msgbus V1 行为契约

## 范围
纯 Go 进程内、非持久化、强类型实时消息总线（`github.com/shenqil/msgbus`），面向模块化单体应用的业务解耦。无 ACK、历史补发、自动重试、事务、Exactly-once。

## 类型化描述符（Topic / Endpoint）
- 所有通信通道通过 `NewTopic[T](subject)` 或 `NewEndpoint[Req, Resp](subject)` 声明一次，由编译器在所有调用点保证负载类型一致，不暴露无类型的原始发布/订阅接口。
- 声明时即校验 subject 为点分 ASCII token（`[A-Za-z0-9_-]`，非空，最长 255 字节），并在进程级全局登记其种类与类型；相同 subject 的一致重复声明允许，冲突声明在启动阶段直接 panic。
- 零值 `Topic` / `Endpoint` 的所有操作返回 `ErrInvalidSubject`。
- 负载直接按值拷贝进强类型 `chan T` / `chan rpcDelivery[Req, Resp]` 邮箱（值结构体与指针均无接口装箱堆分配）；引用类型字段（切片、map、指针）在发布方与各消费方之间浅拷贝共享，必须遵守只读约定（发布后与 Handler 内均不得原地修改）。

## Publish / Subscribe / Queue
- 调用者必须使用非 nil Context。`Topic.Publish` 异步于业务处理：返回 `nil` 表示发布已被接受，不承诺消息实际入队或业务成功。
- `Topic.Subscribe` 为广播模式，每个订阅实例收到每条消息；`Topic.QueueSubscribe` 为队列组模式，每个 `(topic, queue)` 组通过原子轮询（跳过满载成员）最多投递给 1 个成员。普通订阅与不同队列组互不排斥。
- 单订阅按实际入队顺序串行执行；需要并发消费时对同一 `(topic, queue)` 调用多次 `QueueSubscribe`。
- 注册 Context 仅约束注册过程，不控制订阅存活时间。事件 Handler Context 跟随订阅生命周期，在 `Unsubscribe` 或 `Close` 时取消。
- 无订阅时不缓冲，不重放；慢消费者满载时采用 Drop Newest（计入 `Stats.Dropped`）。

## Endpoint RPC（Serve / Call）
- `Endpoint.Serve` 的所有注册实例自动组成同一个负载均衡组（不占用 `Stats.QueueGroups`），多次调用即可并发处理；`Endpoint.Call` 轮询投递（优先选择空闲实例以避免慢请求队头阻塞，全部繁忙时入队未满载实例）并同步等待响应。
- 无可用服务端时返回 `ErrNoResponders`；所有服务端满载或在途请求达到 `MaxPendingRequests` 时返回 `ErrOverloaded`（计入 `Stats.RequestOverloaded`，不计入 `Stats.Dropped`）。
- 当某个 `Endpoint.Serve` 实例调用 `Unsubscribe` 时，其队列中尚未执行的 RPC 请求若存在同 Endpoint 的其他可用实例则自动转移投递（成功转移不重复计入 `Enqueued`，亦不计入 `Discarded`），否则立即向调用方快速失败返回 `ErrNoResponders` 或 `ErrOverloaded`（计入 `Discarded`，绝不静默挂起等待超时）。
- `Call` 在调用方未设置 Deadline 时默认超时 5 秒（`Options.RequestTimeout`）；调用方显式设置的 Deadline 优先。
- 每次 `Call` 使用独立直连泛型 `rpcCall[Resp]` 会合结构，无 `_INBOX` 字符串地址与全局 Pending Map。
- `Endpoint` 服务端 Handler Context 继承调用方的 `ctx`（保留 Value、Deadline 与取消信号），并在调用方取消/超时、Handler 返回、`Unsubscribe` 或 `Close` 时取消。
- 服务端返回的业务 `error` 原样透传给 `Call`（支持 `errors.Is`/`errors.As`），且出错时返回值恒为零值 `Resp`；`Resp` 为接口类型且返回 `(nil, nil)` 时自然返回零值 `nil`。
- 服务端 Handler panic 时立即向调用方回传包装后的 `ErrHandlerPanic`（快速失败），同时递增 `HandlerPanics` 并触发 `OnPanic`。
- 同步 `Call` 禁止形成循环依赖；同一串行 Handler 不应同步等待自身所需的另一条消息。

## 生命周期
- `New(Options)` 直接就绪，不支持零值 `Bus`。启动外部入口前注册所有业务订阅。
- `Subscription.Unsubscribe()` 幂等、不等待 Handler；停止接收新消息，取消订阅 Context，清理队列积压。等待 `<-sub.Done()` 才保证 Worker 已退出。Handler 可取消自身订阅，但不得同步等待自身 `Done()` 或 `Bus.Close()`。
- `Close(ctx)` 幂等，状态迁移 `Running -> Closing -> Closed`。即便 `ctx` 已取消也会启动关闭（无活跃 Worker 时直接同步完成关闭并返回 `nil`）：停止新操作、清理订阅、唤醒等待中的 `Call` 返回 `ErrClosed`。关闭超时不强杀 goroutine，状态维持 `Closing`，可再次调用继续等待。
- Handler panic 被恢复并计数，不自动重试；可通过 `Options.OnPanic(PanicInfo)` 在锁外接收 subject、queue、panic 值与堆栈（自带独立恢复边界）。

## 并发与资源控制
- 路由表使用 `sync.RWMutex`（`Publish`/`Call` 仅持读锁），每个 `Subscription` 使用独立互斥锁管理自身状态与泛型 mailbox，统计计数使用原子操作；锁顺序严格单向（`Bus.mu` -> `Subscription.mu`）。
- 容量通过 `MaxPendingMessages`、`MaxSubscriptions`、`MaxPendingRequests`（CAS 无超调控制）约束。
- `Stats()` 独立读取各原子计数，返回近似时刻视图，适合监控定期采集。
