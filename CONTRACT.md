# Message Bus V1 行为契约

## 范围
公共 API 只定义非持久化实时通信。无 ACK、历史补发、自动重试、事务、Exactly-once。当前仅有 Memory Driver，未来 Driver 必须运行 `bustest.Run` 并补充自己的并发/故障测试。公共契约不要求所有 Driver 的内部指标、容量或调度算法完全一致。

## Publish / Subscribe / Queue
- 调用者必须使用非 nil Context，并保证方法返回前不并发修改传入 Message（包括 Data/Header）。返回后可修改或复用。每次接受的投递都有独立副本，Handler 可修改自己的消息。
- 普通订阅每个匹配实例最多接收一次；每个匹配的 `(subject, queue)` 组最多接收一次。普通订阅与不同队列组互不排斥。没有订阅者时 Publish 返回 nil。
- Publish 异步于业务处理：nil 表示发布操作已被接受，不承诺消息实际入队、业务成功或没有丢弃。没有跨订阅原子广播，也不保证全局顺序。Memory 单订阅按实际入队顺序串行执行。
- Memory 只支持精确匹配。Subject 为点分 ASCII token，token 字符为 `[A-Za-z0-9_-]`，不可为空，最长 255 字节。Queue 为 `[A-Za-z0-9_.-]`，最长 128 字节且非空。`_INBOX` / `_INBOX.*` 保留，禁止业务注册订阅或 Request 到该命名空间；回复由 Publish 发送。Header 键为 `[A-Za-z0-9_-]`，1–128 字节，值不得包含 CR/LF/NUL。键区分大小写，建议应用使用一致的大小写，不混用大小写变体。
- Subscribe / QueueSubscribe 返回成功时订阅已注册。注册 Context 仅约束注册过程，不控制订阅存活时间。Handler Context 独立于发布/请求方；单次 Handler 返回时取消，Unsubscribe/Close 时也取消。
- 无订阅时不缓冲，不重放。慢消费者或资源额度不足可导致丢弃。Memory 使用 Drop Newest 和 Round Robin + 跳过无法入队成员。普通订阅先于队列组路由；全局额度耗尽时可能存在偏置，无公平性承诺。

## Request / Reply
- Request 自动设置 Reply；调用方不得设置已有 Reply。Pending 注册先于分发。没有匹配时 Memory 返回 ErrNoResponders；有匹配但全部不能入队时返回 ErrOverloaded；Pending 数达到上限也返回 ErrOverloaded。未来 Driver 无法确认无应答者/过载时可返回超时。
- Request 在调用方未设置 Deadline 时默认超时 5 秒（可配置）；调用方显式设置的 Deadline 优先。请求取消不会撤销已经入队或执行的业务。业务需独立处理幂等性及错误协议。
- 使用 `messagebus.Respond` 或 Publish 到收到的 Reply。第一个在请求未取消且资源足够时成功接收的回复生效；重复、未知或过期回复丢弃。已接受的回复可赢得与取消竞争的情况；若 Close 先清理 Pending，则返回 ErrClosed。响应的 Subject 为回复地址，不是请求主题。
- 回复也受全局额度限制。极端满载时回复可能被丢弃，即使服务端 Respond 返回 nil；请求可能因此超时。V1 不为回复预留独立预算。
- 同步 Request 禁止形成循环依赖；同一串行 Handler 不应同步等待自身所需的另一条消息。建议 RPC 服务使用同名队列组避免重复执行；多个不同组或普通订阅都可能执行同一请求，第一条回复获胜不等于只执行了一次。

## 生命周期
- Memory `New` 直接就绪，Bus 需要显式构造，不支持零值。启动入口前注册所有业务订阅。Unsubscribe 幂等、不等待 Handler；停止接收新消息，取消 Handler Context，释放队列积压。已在 Worker 中标记为开始的 Handler 可能在 Unsubscribe 返回后才实际进入函数；等待 Done 才保证退出。
- Close 幂等，Running -> Closing -> Closed。即便等待 Context 已取消，也启动关闭；停止新操作，清理订阅和 Pending，唤醒等待请求者。未开始处理的消息丢弃；已开始的 Handler 协作退出。Close 超时不强杀 goroutine，状态维持 Closing，后续可以再次等待。Closed 表示内部 Worker 已退出、路由和 Pending 已清理，不保证所有外部调用方 goroutine 已返回。
- Handler 可取消自身订阅，但不得同步等待自身 Done；不得同步等待 Bus.Close（否则可能等待自己退出）。启动和关闭应由 Bootstrap 管理。
- Handler panic 被恢复并计数，不自动重试；Memory 可选通过 `Options.OnPanic` 获取 subject、queue、panic 值与堆栈用于日志/告警（在锁外回调）。Handler 内自行启动的 goroutine 不受 Bus 管理；其 panic 不由 Bus 捕获。

## 资源与可观测性
- 配置限制的是总线管理的逻辑额度，不是堆或 RSS：每条消息计费 128 + Subject/Reply/Data 字节 + 每 Header 键 64 + 键字节 + 每个值 32 + 值字节。额外的 channel/map/goroutine/runtime 开销不精确计入；业务持有或扩展消息也不受限。计数包括待执行和执行中投递，回复在被请求取走前计入全局字节。
- MaxSubscriptions 限制尚未退出的 Worker 数，而不只是当前路由中的订阅数；MaxPendingRequests 限制未被调用方取走的 Pending 数。无每次 Request 专属订阅或内部 Worker。
- Stats 是一致性快照：Published 包括接受发布的 Request/Reply；Enqueued 为订阅投递成功次数；Dropped 为未入队的普通订阅/队列组投递次数；Discarded 为已入队但因停止而未开始处理次数；Handled 包含 panic 的 Handler 结束次数；HandlerPanics 单独计数；PendingMessages 不含等待取走的回复，PendingBytes 包含。LateReplies 包含重复/未知/过期回复，DroppedReplies 为回复额度不足。没有日志回调，建议业务监控定期采集 Stats。Stats 不记录消息内容。
- 所有状态、路由、入队与额度由一把锁管理；锁内不执行用户回调、不等待消费者。对大消息、高 fan-out 存在锁竞争与内存复制开销。Context 不保证中断已经进入临界区的操作。

## 未来兼容
公共 API 与传输实现分离，业务仅注入接口。NATS/Redis 适配器必须明确就绪、重连、无应答者和队列组语义；不允许把 QueueSubscribe 静默降级成广播。当前未实现或验证任何外部 Driver；可靠消息/事务 Outbox 应采用独立契约。
