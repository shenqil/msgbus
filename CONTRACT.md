# msgbus 行为契约

## 范围

纯 Go 进程内、非持久化、强类型、全异步的消息总线（`github.com/shenqil/msgbus`），进程级单例，面向模块化单体应用的业务解耦。没有 ACK、历史补发、自动重试、事务。没有 `Bus` 对象，也没有 `Close`：进程退出时所有未处理消息随之丢弃。

## 主题模式

一个主题是广播、队列或请求/应答之一，在声明时固定，不能混用。

| 声明 | 类型 | 语义 |
| --- | --- | --- |
| `NewTopic[T](subject, maxLen)` | `Topic[T]` | 广播：每个订阅者收到每条消息 |
| `NewQueue[T](subject, maxLen)` | `Queue[T]` | 队列：每条消息只由 1 个订阅者处理 |
| `NewEndpoint[Req, Resp](subject, maxLen)` | `Endpoint[Req, Resp]` | 请求/应答：每个请求只由 1 个服务者处理，并返回结果 |

- 三个类型各自只有自己的方法，所以把一种模式的语义用在另一种模式上，编译不通过。
- 同一 subject 用另一种模式、另一种负载类型（Endpoint 为 `Req` 或 `Resp`）或另一个 `maxLen` 重复声明，在启动阶段 panic。完全一致的重复声明返回同一个主题。
- `maxLen` 为负数时 panic。
- subject 必须是点分 ASCII token（`[A-Za-z0-9_-]`，非空，最长 255 字节）。
- 零值 `Topic` / `Queue` / `Endpoint` 的所有操作返回 `ErrInvalidSubject`。
- 负载按值传递；切片、map、指针字段浅拷贝共享，发布后与 Handler 内都必须视为只读。

## 对外方法

`Topic[T]` 与 `Queue[T]` 都有：

| 方法 | 说明 |
| --- | --- |
| `Publish(v) error` | 发布，立即返回 |
| `Subscribe(h) (*Subscription, error)` | 订阅（广播订阅者 / 队列消费者） |
| `Stats() TopicStats` | 积压与计数快照 |

另有 `Subscription.Unsubscribe()`（幂等、不等待）、`Subscription.Done()`、包级 `Stats()` 与 `SetOnPanic(f)`。

## 发送（两种模式相同）

- `Publish` 只把消息交给该主题并立即返回，不调用 Handler，不等待任何消费者。
- 返回 `nil` 只表示已被接受，不表示已入队或已处理。
- 没有订阅者时消息直接丢弃，计入 `Discarded`，不缓冲、不补发。

## 队列长度（maxLen）

- `maxLen` 在声明时给出，限制**等待中**的消息数，不含正在执行的那条，也不含已交给空闲消费者的那条。
- `maxLen == 0`：无上限，不丢消息，消费慢于生产时内存增长，直到消费者追上。
- `maxLen > 0`：等待的消息数达到 `maxLen` 后，新消息直接丢弃，不阻塞发布方，计入 `Dropped`。
- Topic 的限制按订阅者分别计算：某个订阅者的队列满了，只丢它自己的新消息，其他订阅者不受影响。
- Queue 的限制作用于整个队列：有空闲消费者时一定接收；所有消费者都忙且等待数已达上限时才丢。

## 广播（Topic）

- 每个订阅者有自己的队列，`Publish` 把消息放进每个订阅者的队列。订阅者在自己的 goroutine 里按自己的速度消费，互不影响。
- 单个订阅者串行、按发布顺序执行 Handler。不同订阅者之间不保证相对顺序。
- 订阅者取走消息（开始执行 Handler）后，该消息从它的队列中移除；所有订阅者都取走后，这条消息不再占用内存。
- 新订阅者的队列从空开始，只收到订阅之后发布的消息。
- 订阅者退订时，它尚未取走的积压被丢弃（计入 `Discarded`），内存立即释放。
- 内存占用与订阅者数成正比：一条消息的值会在每个订阅者的队列里各存一份（切片、map、指针字段仍然共享）。

## 队列（Queue）

- 有空闲消费者时，随机选一个空闲消费者立即交给它。消费者全部繁忙时，消息存入队列，最先空闲的消费者取走，按发布顺序出队。
- 单个消费者串行执行；需要并发时，多次调用 `Subscribe`，并行度等于消费者数。完成顺序不保证。
- 没有消费者时，消息丢弃。最后一个消费者退订时，队列里仍在等待的消息一并丢弃。
- 消费者退订时，若已被分配但尚未开始执行的消息，会重新分发给其他消费者；等待中的消息属于整个队列，不受影响。

## 请求/应答（Endpoint）

| 方法 | 说明 |
| --- | --- |
| `Serve(h) (*Subscription, error)` | 注册服务者，`h` 为 `func(ctx, Req) (Resp, error)`，多次调用即增加并发 |
| `CallAsync(ctx, req) *Reply[Resp]` | 立即返回 |
| `Call(ctx, req) (Resp, error)` | 等价于 `CallAsync(ctx, req).Wait(ctx)` |
| `Reply.Done()` / `Result()` / `Wait(ctx)` | 取结果；`Wait` 只结束这次等待，不取消调用，结果与 `ctx` 同时就绪时返回结果 |

- 调度与 Queue 相同：随机交给空闲的服务者，全忙则排队，`maxLen` 限制等待中的请求数。
- 与 Queue 的区别是处理不了的请求不会静默丢弃，调用方立刻得到错误，不挂起：没有服务者、最后一个服务者退订时仍在排队的请求返回 `ErrNoResponders`；全忙且等待数已达 `maxLen` 返回 `ErrOverloaded`；Handler panic 返回 `ErrHandlerPanic`（同时计数并触发 `SetOnPanic`）。
- Handler 返回的错误原样透传（`errors.Is` / `errors.As` 可用），此时 `Resp` 为零值。
- Handler 的 `ctx` 继承调用方 `ctx` 的值、截止时间和取消，并在服务者退订时取消。服务者在执行中退订时，Handler 返回的错误（通常是 `context.Canceled`）原样交给调用方。
- 排队期间调用方 `ctx` 已结束的请求不会被执行；`ctx` 到期时 `Reply.Done()` 不会自动关闭，限时请用 `Call` 或 `Wait(ctx)`。
- 至多一次，不重试：调用方放弃后，服务者仍可能已经执行了请求。没有默认超时。调用环（Handler 同步调用自己所在的 Endpoint，或 A 调 B、B 又调 A）在服务者都忙时会死锁到 `ctx` 结束。
- 统计：`Published` 是走到入队判定的调用数，`Handled` 包含因调用方已放弃而被跳过的请求，`Dropped` 是 `ErrOverloaded` 的次数，`Discarded` 是 `ErrNoResponders` 的次数。

## 主题隔离

- 每个主题有自己的互斥锁和队列，主题之间没有共享锁或队列。一个主题的 Handler 阻塞，不影响其他主题。
- 锁只在 O(1) 或 O(订阅者数) 的指针和下标更新期间持有，从不在 Handler 执行期间持有。

## 生命周期与 Context

- Handler 的 `context.Context` 跟随订阅生命周期，在 `Unsubscribe` 时取消。
- `Unsubscribe` 幂等、不等待 Handler。等待 `<-sub.Done()` 才保证 Worker 已退出。Handler 可以取消自身订阅，但不得等待自身的 `Done()`。
- Handler panic 被恢复并计数，Worker 继续处理后续消息，不自动重试。可通过 `SetOnPanic` 在锁外接收 subject、panic 值与堆栈（钩子自身 panic 也会被恢复）。

## 统计

`TopicStats` 的通用字段：`Subject`、`Kind`（`"Topic"`、`"Queue"` 或 `"Endpoint"`）、`MaxLen`、`Published`、`Handled`、`Dropped`（队列满被拒绝）、`Discarded`（无订阅者或退订而丢弃）、`HandlerPanics`。

- Topic：`Subscribers`、每个订阅者的积压 `Lags`。
- Queue 和 Endpoint：`Members`、`Idle`、等待中的 `Pending`。

各字段独立读取，是近似时刻视图。

## 已知取舍

- `maxLen == 0` 时，一个卡死的 Handler 会使其积压无限增长；需要上限请设置 `maxLen`，代价是满时丢新消息。
- 进程崩溃或退出时，所有未处理消息丢失。关键可靠事件请使用持久化设施（如事务 Outbox + 外部 MQ）。
