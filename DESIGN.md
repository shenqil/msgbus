# 设计示意图

图使用 Mermaid，GitHub 和 Kiro 预览可直接渲染。

## 1. 整体结构

进程级单例，每个主题完全独立，有自己的锁。一个主题要么是广播（`NewTopic`），要么是队列（`NewQueue`），要么是 RPC（`NewEndpoint`，见第 6 节），声明时固定。创建时的 `maxLen` 限制等待中的消息数，0 表示无上限。

```mermaid
flowchart LR
    P1([Publisher]) -->|"Publish: 入队后立即返回"| SGT
    P2([Publisher]) -->|"Publish: 立即返回"| SGQ
    P3([Caller]) -->|"CallAsync: 入队后立即返回 Reply"| SGE

    subgraph SGT["Topic order.created (广播, 独立锁)"]
        direction TB
        A["订阅者 A<br/>自己的队列 + goroutine"]
        B["订阅者 B<br/>自己的队列 + goroutine"]
        C["订阅者 C<br/>自己的队列 + goroutine"]
    end

    subgraph SGQ["Queue task.email (队列, 独立锁)"]
        direction TB
        GQ["待处理队列 + 空闲消费者表"]
        GQ --> M1["消费者 1"]
        GQ --> M2["消费者 2"]
    end

    subgraph SGE["Endpoint rpc.user.get (RPC, 独立锁)"]
        direction TB
        GE["待处理队列 + 空闲服务者表<br/>请求自带应答槽"]
        GE --> V1["服务者 1"]
        GE --> V2["服务者 2"]
    end
```

## 2. 广播：每个订阅者一个队列

```mermaid
flowchart TD
    Pub([Publish v]) --> Lock["持主题锁"]
    Lock --> Has{"有订阅者?"}
    Has -- 否 --> Disc["丢弃, Discarded+1"]
    Has -- 是 --> Each["遍历每个订阅者"]
    Each --> Full{"maxLen > 0 且<br/>该订阅者队列已满?"}
    Full -- 是 --> Drop["只对它丢弃, Dropped+1"]
    Full -- 否 --> Push["v 追加到它的队列"]
    Push --> Wake["若它空闲则唤醒"]
    Drop --> Next{"还有订阅者?"}
    Wake --> Next
    Next -- 是 --> Each
    Next -- 否 --> Ret(["解锁并返回"])
```

订阅者循环（每个订阅者一个 goroutine）：

```mermaid
flowchart TD
    S([开始]) --> L["持锁"]
    L --> R{"已退订?"}
    R -- 是 --> X([退出])
    R -- 否 --> Q{"自己的队列非空?"}
    Q -- 是 --> T["队首出队"]
    T --> U["解锁"] --> H["执行 Handler (锁外)"] --> L
    Q -- 否 --> I["标记空闲, 解锁, 等待唤醒"] --> L
```

示例：A 每秒处理 100 条，B 处理 50 条，C 处理 20 条。1 秒的窗口开始时一次性发布 50 条（`maxLen = 0`，不丢消息）。

每条消息的处理时间：A 10 ms，B 20 ms，C 50 ms。50 条处理完所需时间：A 0.5 秒，B 1 秒，C 2.5 秒。

```text
time(s)  0         1         2    2.5
         |---------|---------|----|
A 100/s  █████░░░░░░░░░░░░░░░░░░░░    0.5 秒处理完, 之后空闲
B  50/s  ██████████░░░░░░░░░░░░░░░    1.0 秒处理完, 刚好消费完
C  20/s  █████████████████████████    2.5 秒处理完, 一直在慢慢消费

█ 处理中    ░ 空闲        每格 0.1 秒
```

各订阅者自己队列里剩余（等待 + 正在处理）的消息数：

| 时间 | 0 秒 | 0.5 秒 | 1.0 秒 | 1.5 秒 | 2.0 秒 | 2.5 秒 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A（100/s） | 50 | 0 | 0 | 0 | 0 | 0 |
| B（50/s） | 50 | 25 | 0 | 0 | 0 | 0 |
| C（20/s） | 50 | 40 | 30 | 20 | 10 | 0 |

A、B 在 C 还在处理的时候已经处理完并空闲，它们不会等 C。如果 50 条是在 1 秒内匀速发布而不是一次性发布，A 和 B 的处理能力不低于发布速率，因此队列里几乎不积压，只有 C 会积压，最多约 30 条，出现在第 1 秒末。

积压只存在于 C 自己的队列里。若设了 `maxLen`，C 的队列满后只丢 C 的新消息，A 和 B 不受影响。

## 3. 队列：随机空闲，全忙则排队

```mermaid
flowchart TD
    Pub([Publish v]) --> Lock["持主题锁"]
    Lock --> Has{"有消费者?"}
    Has -- 否 --> Disc["丢弃, Discarded+1"]
    Has -- 是 --> Idle{"有空闲消费者?"}
    Idle -- 是 --> Pick["随机选 1 个空闲消费者, 从空闲表移除"]
    Pick --> Hand["v 放入它的交接槽, 唤醒它"]
    Idle -- 否 --> Full{"maxLen > 0 且<br/>待处理队列已满?"}
    Full -- 是 --> Drop["丢弃, Dropped+1"]
    Full -- 否 --> Pend["v 追加到待处理队列"]
    Hand --> Ret(["解锁并返回"])
    Pend --> Ret
    Drop --> Ret
    Disc --> Ret
```

消费者循环：

```mermaid
flowchart TD
    S([开始]) --> L["持锁"]
    L --> R{"已退订?"}
    R -- 是 --> X([退出])
    R -- 否 --> Slot{"交接槽有消息?"}
    Slot -- 是 --> Run["取出消息"]
    Slot -- 否 --> P{"待处理队列非空?"}
    P -- 是 --> Pop["队首出队"]
    P -- 否 --> Park["加入空闲表, 解锁, 等待唤醒"] --> L
    Pop --> Run
    Run --> U["解锁, 执行 Handler (锁外)"] --> L
```

不变量：待处理队列非空时，空闲表一定为空。有空闲消费者时一定接收，`maxLen` 只限制必须等待的消息。

## 4. 主题隔离

```mermaid
flowchart LR
    subgraph A["Topic A"]
        MA["mu"] --- SA["各订阅者的队列"]
    end
    subgraph B["Queue B"]
        MB["mu"] --- SB["待处理队列 / 消费者"]
    end
    subgraph C["Endpoint C"]
        MC["mu"] --- SC["待处理队列 / 服务者"]
    end
    PA([Publish A]) --> MA
    PB([Publish B]) --> MB
    PC([CallAsync C]) --> MC
```

- `Topic[T]`、`Queue[T]` 和 `Endpoint[Req, Resp]` 直接持有自己的状态指针，Publish 不经过任何全局表或全局锁。
- 锁只在 O(订阅者数) 的入队和标志位更新期间持有，不在 Handler 执行期间持有。

## 5. 订阅者生命周期

```mermaid
stateDiagram-v2
    [*] --> Active: Subscribe
    Active --> Active: 取走消息, 执行 Handler
    Active --> Removed: Unsubscribe
    Removed --> Exited: 当前 Handler 返回后 Worker 退出
    Exited --> [*]: Done() 关闭
```

退订时：

| 类型 | 处理 |
| --- | --- |
| 广播订阅者 | 丢弃它自己队列里尚未取走的积压，内存立即释放 |
| 队列消费者 | 已分配但未开始的消息重新分发给其他消费者（队列已满则丢弃）；待处理队列留给其他消费者 |
| 最后一个队列消费者 | 待处理队列整体丢弃 |
| Endpoint 服务者 | 已分配未开始的请求转交其他服务者，转交时队列已满则调用方得到 `ErrOverloaded`；排队的请求留给其他服务者 |
| 最后一个 Endpoint 服务者 | 排队的请求全部以 `ErrNoResponders` 完成（见 6.8） |

## 6. Endpoint RPC

Endpoint 是第三种主题模式：请求/应答。它不另起一套调度，而是复用队列：一个请求就是队列里的一条消息，只是多带了一个"应答槽"，并且在原本会静默丢弃的地方改为立刻通知调用方。实现只有 `endpoint.go` 一个文件，队列只多了一个 `reject` 钩子。

### 6.1 接口

| 接口 | 说明 |
| --- | --- |
| `NewEndpoint[Req, Resp](subject, maxLen)` | 声明，规则与 Topic、Queue 相同；`Req`、`Resp`、`maxLen` 任一不同都算冲突，启动时 panic |
| `Serve(h) (*Subscription, error)` | 注册服务者，`h` 为 `func(ctx, Req) (Resp, error)`；多次调用即增加并发 |
| `CallAsync(ctx, req) *Reply[Resp]` | 立即返回，从不阻塞 |
| `Call(ctx, req) (Resp, error)` | 等价于 `CallAsync(ctx, req).Wait(ctx)` |
| `Reply.Done()` | 回复有结果时关闭 |
| `Reply.Result()` | 等待并返回 `(Resp, error)`，可多次调用 |
| `Reply.Wait(ctx)` | 同 `Result`，但 `ctx` 先结束时这次等待返回 `ctx.Err()`，**不改变调用本身**；结果与 `ctx` 同时就绪时返回结果 |

约定：

- 失败也是让返回的 `Reply` 立刻完成，调用方只有一个取结果的路径。
- 新增 3 个哨兵错误：`ErrNoResponders`、`ErrOverloaded`、`ErrHandlerPanic`。
- 没有默认超时，调用方必须传非 nil 的 `ctx`。
- 至多一次，没有重试：调用方超时返回，不代表服务者没有执行。
- 每个请求只有一个应答，不做流式响应。

### 6.2 与 Queue 共用的结构

```mermaid
flowchart TB
    subgraph SHARED["queueState (Queue 与 Endpoint 共用)"]
        direction TB
        MU["主题锁 mu"]
        PEND["pending: 等待队列, 受 maxLen 限制"]
        IDLE["idle: 空闲服务者表"]
        MEM["members: 全部服务者"]
        REJ["reject 钩子 (可选, 锁外调用)<br/>条目没有被执行就被拒绝时通知调用方"]
    end

    Q["Queue[T]<br/>条目 = 消息 T<br/>reject 为空: 静默丢弃并计数"]
    E["Endpoint[Req, Resp]<br/>条目 = *rpcCall<br/>reject = 让回复以错误完成"]

    Q --> SHARED
    E --> SHARED
```

| | Queue | Endpoint |
| --- | --- | --- |
| 条目 | 消息 `T` | 请求 `*rpcCall[Req, Resp]`（含应答槽） |
| 调度 | 随机空闲，全忙则排队 | 完全相同 |
| 没有消费者 / 队列满 | 静默丢弃，计入 `Discarded` / `Dropped` | 同样计数，**并且**让调用方立刻得到错误 |
| Handler | `func(ctx, T)` | `func(ctx, Req) (Resp, error)` |

### 6.3 一次成功调用的内部过程

```mermaid
sequenceDiagram
    participant C as 调用方
    participant E as Endpoint (主题锁)
    participant S as 空闲的服务者 worker
    participant R as Reply (应答槽)

    C->>R: CallAsync: 创建 rpcCall (含 Reply)
    C->>E: publish(call)
    E->>E: 持锁: 随机选 1 个空闲服务者, 放入它的交接槽
    E-->>S: 唤醒
    E-->>C: 解锁, CallAsync 立即返回 Reply
    S->>S: 取出 call, 解锁
    S->>S: 派生 Handler ctx (继承调用方 ctx, 随服务者退订取消)
    S->>S: 执行 Handler(ctx, req)
    S->>R: finish(resp, err), 关闭 Done
    R-->>C: Result 或 Wait 返回
```

### 6.4 CallAsync 的入口与排队判定

```mermaid
flowchart TD
    A(["CallAsync(ctx, req)"]) --> B["创建 rpcCall 与 Reply"]
    B --> Z{"零值 Endpoint?"}
    Z -- 是 --> F1["Reply 以 ErrInvalidSubject 完成"]
    Z -- 否 --> X{"ctx 已结束?"}
    X -- 是 --> F2["Reply 以 ctx.Err() 完成"]
    X -- 否 --> P["publish(call), 持主题锁"]
    P --> M{"有服务者?"}
    M -- 否 --> R1["解锁后 reject: ErrNoResponders<br/>Discarded+1"]
    M -- 是 --> I{"有空闲服务者?"}
    I -- 是 --> H["随机选一个, 放入交接槽并唤醒"]
    I -- 否 --> L{"maxLen > 0 且 pending 已满?"}
    L -- 是 --> R2["解锁后 reject: ErrOverloaded<br/>Dropped+1"]
    L -- 否 --> Q["追加到 pending 队尾"]
    F1 --> RET
    F2 --> RET
    R1 --> RET
    R2 --> RET
    H --> RET
    Q --> RET(["返回 Reply (可能已经完成)"])
```

### 6.5 服务者取到请求之后

```mermaid
flowchart TD
    T(["worker 取出条目"]) --> D{"调用方 ctx 已结束?"}
    D -- 是 --> SK["不执行, Reply 以 ctx.Err() 完成"]
    D -- 否 --> CX["派生 Handler ctx:<br/>继承调用方 ctx 的值/截止/取消<br/>服务者退订时也取消"]
    CX --> RUN["执行 Handler(ctx, req)"]
    RUN --> OK{"正常返回?"}
    OK -- 是 --> FIN["finish(resp, err)<br/>err 非空时 resp 置零"]
    OK -- "panic" --> PN["defer: Reply 以 ErrHandlerPanic 完成"]
    PN --> RP["panic 继续上抛,<br/>由 runHandler 恢复, 计数, 触发 SetOnPanic"]
    FIN --> REL["释放派生 ctx, 继续取下一个"]
    RP --> REL
    SK --> REL
```

- 调用方的 `ctx` 在排队期间结束时，请求不会被执行。检查只是一次 `ctx.Err()`，不需要额外机制。
- panic 不在 Endpoint 里 `recover`，而是用 `defer` 检查"Handler 是否正常返回"。panic 仍由统一的 `runHandler` 恢复、计数和上报，Endpoint 只负责保证调用方不会一直等。

### 6.6 回复与 Wait

```mermaid
stateDiagram-v2
    [*] --> Pending: CallAsync
    Pending --> Done: 服务者应答 (Handler 返回)
    Pending --> Done: 被拒绝 (无服务者, 已满, 最后服务者退订)
    Pending --> Done: 排队期间调用方 ctx 已结束, 被跳过
    Pending --> Done: Handler panic
    Done --> [*]: Done() 已关闭, Result 可读
```

每个请求同一时刻只有一个持有者（队列、交接槽或某个 worker），所以正常情况下只会完成一次；`finish` 里的原子标志只是兜底。

**`Wait(ctx)` 只是等待，不改变调用：**

| 用法 | 结果 |
| --- | --- |
| `Call(ctx, req)` | 同一个 `ctx` 管调用，也管等待。`ctx` 结束时返回 `ctx.Err()`，Handler 的 `ctx` 同时被取消 |
| `rep.Wait(shortCtx)`，`shortCtx` 先结束 | 这次 `Wait` 返回 `shortCtx.Err()`，调用**仍在进行**，之后可以再次 `Wait` 或 `Result` |
| 多个 goroutine 等同一个 `*Reply` | 互不影响，一个等待者超时不会取消别人的结果 |
| 结果与 `ctx` 同时就绪 | 返回结果 |

**`Done()` 不会因为 `ctx` 到期而自动关闭。** 排队中的请求，要等到服务者取到它（并发现 `ctx` 已结束）或被拒绝时，回复才完成。要限时请用 `Call` 或 `Wait(ctx)`。这是为了不为每次调用多注册一个到期回调。

### 6.7 Context 的关系

```mermaid
flowchart LR
    CALLER["调用方 ctx<br/>值 / 截止时间 / 取消"] --> HCTX["Handler ctx"]
    SUB["服务者订阅 ctx<br/>退订时取消"] -. "AfterFunc: 取消" .-> HCTX
    HCTX --> H["Handler"]
```

- Handler 能读到调用方放进 `ctx` 的值，并在调用方超时、取消或服务者退订时收到取消信号。
- 服务者在 Handler 执行中退订时，Handler 返回的错误（通常是 `context.Canceled`）原样交给调用方。调用方无法据此区分"自己取消"和"服务者被停掉"，需要的话可以在 Handler 里自行转换错误。
- 每次执行都要派生一个 Handler `ctx`，这是固定成本，见 6.11。

### 6.8 服务者退订时

```mermaid
flowchart TD
    U(["服务者 Unsubscribe"]) --> LK["持主题锁, 从 members / idle 移除"]
    LK --> LAST{"还剩其他服务者?"}
    LAST -- 否 --> DR["取出 pending 里全部请求<br/>以及它交接槽里的请求"]
    DR --> RJ1["解锁后逐个 reject: ErrNoResponders<br/>Discarded += 数量"]
    LAST -- 是 --> HAS{"交接槽里有已分配<br/>但未开始的请求?"}
    HAS -- 否 --> DONE1["pending 留给其他服务者"]
    HAS -- 是 --> RD["重新分发: 空闲服务者 / pending"]
    RD --> FULL{"pending 已满?"}
    FULL -- 是 --> RJ2["解锁后 reject: ErrOverloaded<br/>Dropped+1"]
    FULL -- 否 --> DONE2["转交成功"]
    RJ1 --> CAN["取消该服务者的订阅 ctx"]
    RJ2 --> CAN
    DONE1 --> CAN
    DONE2 --> CAN
    CAN --> EXEC["正在执行的 Handler 收到 ctx 取消,<br/>返回后 worker 退出, Done 关闭"]
```

所有 `reject` 都在释放主题锁之后调用。`reject` 只是完成一个 `Reply`（关闭一个 channel），不会阻塞。

### 6.9 数据如何传递：参数过去，结果回来

名词：**调用方**是调用 `Call` / `CallAsync` 的一侧，**服务者**是 `Serve` 注册的 Handler 一侧。参数从调用方到服务者，结果（`Resp` 和 `error`）从服务者回到调用方。两个方向都不经过序列化，也不经过 `any` 装箱，全程是泛型类型 `Req` 和 `Resp` 的值传递。

#### 去程：参数 `req`

```mermaid
flowchart LR
    CALLER["调用方<br/>CallAsync(ctx, req)"]
    subgraph OBJ["一个 rpcCall 对象 (堆上, 只分配一次)"]
        direction TB
        REQ["req Req<br/>(参数的一份拷贝)"]
        CTX["ctx (调用方的)"]
        REPLY["Reply: done / resp / err"]
    end
    Q["待处理队列 pending<br/>或服务者的交接槽<br/>(只存 *rpcCall 指针)"]
    W["服务者 worker<br/>取出 *rpcCall"]
    H["Handler(ctx, req Req)"]

    CALLER -- "① req 按值拷入" --> REQ
    OBJ -- "② 把指针放入队列, 不拷贝对象" --> Q
    Q -- "③ 取出指针" --> W
    W -- "④ h(ctx, c.req) 按值传参" --> H
```

1. 调用方的 `req` 按值拷入 `rpcCall.req`，这是唯一一次把参数放进总线。之后调用方改动自己手里的变量不会影响已发出的请求。
2. 队列和交接槽里存的是 `*rpcCall` 指针，所以排队、转交给别的服务者都不会再拷贝参数。
3. 服务者取出指针，把 `c.req` 按值传给 Handler。Handler 拿到的是自己的一份拷贝。
4. 参数里的切片、map、指针字段只拷贝头部，底层数据仍与调用方共享，必须按只读使用（见下表）。

#### 回程：结果 `resp` 和 `error`

```mermaid
flowchart RL
    H["Handler 返回<br/>(resp Resp, err error)"]
    FIN["finish(resp, err)<br/>原子标志兜底, 只写一次"]
    subgraph REPLY["同一个 rpcCall 里的 Reply"]
        direction TB
        RESP["resp Resp"]
        ERR["err error"]
        DONE["done chan<br/>(close 即发布)"]
    end
    RES["调用方<br/>Result() / Wait(ctx)"]

    H -- "⑤ 按值返回" --> FIN
    FIN -- "⑥ err 非空则 resp 置零, 再写入" --> RESP
    FIN --> ERR
    FIN -- "⑦ 写完后 close(done)" --> DONE
    DONE -- "⑧ 调用方 <-done 之后读取" --> RES
    RESP --> RES
    ERR --> RES
```

5. Handler 返回 `(Resp, error)`。
6. `finish` 用一个原子标志兜底，保证结果只写一次。如果 `err` 不为空，`Resp` 被置为零值，调用方不会拿到半成品。
7. 先写 `resp` 和 `err`，最后才 `close(done)`。
8. 调用方在 `<-done` 返回后再读 `resp` 和 `err`。channel 的关闭保证了这次读一定能看到前面的写，所以读结果不需要加锁。

#### 完整时序

```mermaid
sequenceDiagram
    participant C as 调用方
    participant R as rpcCall (含 Reply)
    participant Q as 队列 / 交接槽
    participant S as 服务者 worker
    participant H as Handler

    C->>R: 新建 rpcCall, req 拷入
    C->>Q: 放入 *rpcCall 指针
    C-->>C: 立即拿到 *Reply (指向同一个对象)
    Q->>S: 空闲服务者取出指针
    S->>H: h(ctx, c.req), 参数按值传入
    H-->>S: 返回 (resp, err)
    S->>R: finish: 写 resp 和 err, 然后 close(done)
    R-->>C: Result 或 Wait 返回 (resp, err)
```

调用方拿到的 `*Reply` 和队列里的 `*rpcCall` 指向同一个堆对象。应答不需要查表，也不需要地址字符串，直接写回这个对象。

#### 什么被拷贝，什么被共享

| 数据 | 传递方式 | 说明 |
| --- | --- | --- |
| `req` 本身（结构体、数值、字符串头） | 按值拷贝，去程共两次：进 `rpcCall`，再传给 Handler | 双方各有自己的一份 |
| `req` 里的切片、map、指针指向的数据 | **共享**，不深拷贝 | 在 Handler 返回之前调用方不得修改（调用方因超时提前返回之后，Handler 仍可能在读），Handler 也不得修改；需要修改时自行拷贝 |
| `resp` 本身 | 按值拷贝，回程两次：Handler 返回进 `Reply.resp`，`Result` 再返回给调用方 | |
| `resp` 里的切片、map、指针指向的数据 | **共享** | Handler 返回后不应再修改；调用方可以读，要改自行拷贝 |
| `error` | 同一个值原样传递，不包装 | `errors.Is` / `errors.As` 对调用方可用，错误值的指针身份不变 |
| 出错时的 `resp` | 一律为零值 | 即使 Handler 同时返回了非零的 `resp` |
| `ctx` 里的值 | 调用方 `ctx` 的值对 Handler 可见 | Handler 的 `ctx` 是调用方 `ctx` 的子 `ctx` |
| 调用方 `Wait` 超时之后 Handler 的返回值 | 仍写入 `Reply` | 调用本身没有被取消，之后可以用 `Result` 取到；没人取就随 `Reply` 一起被回收 |

#### 两个常见情形

- **调用方的 `ctx` 先超时**：`Call` 返回 `ctx.Err()`，Handler 的 `ctx` 随调用方一起取消。如果请求已经在执行，Handler 返回的结果仍然写入 `Reply`，但 `Call` 已经返回，没有人读。
- **Handler 返回错误**：调用方拿到的是同一个 `error` 值和零值 `Resp`，不是错误信息的字符串拷贝。

#### 与 Topic、Queue 的对比

| | Topic / Queue | Endpoint |
| --- | --- | --- |
| 去程 | `Publish(v)` 把 `v` 按值拷进订阅者队列（Topic 每个订阅者各一份，Queue 一份） | `req` 按值拷进一个 `rpcCall`，队列里只放指针 |
| 回程 | 没有 | 结果写回同一个 `rpcCall` 里的 `Reply` |
| 引用字段 | 共享，只读 | 共享，只读 |

### 6.10 失败与错误一览

| 情况 | 调用方得到 | 计数 |
| --- | --- | --- |
| 零值 `Endpoint` | `ErrInvalidSubject` | 无 |
| 调用前 `ctx` 已结束 | `ctx.Err()` | 无 |
| 没有服务者 | `ErrNoResponders` | `Published`、`Discarded` |
| 全忙且等待数已达 `maxLen` | `ErrOverloaded` | `Published`、`Dropped` |
| 最后一个服务者退订，请求仍在排队 | `ErrNoResponders` | `Discarded` |
| 已分配未开始的请求，转交时队列已满 | `ErrOverloaded` | `Dropped` |
| Handler 返回错误 | 该错误原样返回（`errors.Is` / `errors.As` 可用），`Resp` 为零值 | `Handled` |
| Handler panic | `ErrHandlerPanic` | `Handled`、`HandlerPanics` |
| 排队期间调用方 `ctx` 结束 | `Call` / `Wait` 立即返回 `ctx.Err()`；请求被服务者取到时不执行，`Reply` 以 `ctx.Err()` 完成 | `Handled` |
| 执行期间调用方 `ctx` 结束 | `Call` 立即返回 `ctx.Err()`；Handler 的 `ctx` 被取消，结果写入 `Reply` | `Handled` |

统计字段含义（Endpoint）：`Published` 是走到入队判定的调用数（不含零值和 `ctx` 已结束的）；`Handled` 是服务者取走并处理完的请求数，**包含**因调用方已放弃而被跳过的；`Dropped` 是 `ErrOverloaded` 的次数；`Discarded` 是 `ErrNoResponders` 的次数。

### 6.11 约束与取舍

**实测（Apple M4，单个服务者）**

| Benchmark | 耗时 | 分配 |
| --- | ---: | ---: |
| `BenchmarkCall` | 635 ns/op | 7 allocs/op |
| `BenchmarkCallParallel`（4 个服务者） | 552 ns/op | 7 allocs/op |
| `BenchmarkCallCancelableCtx` | 682 ns/op | 7 allocs/op |

比旧版 RPC 的 15 次分配少，但不能做到 Topic、Queue 那样的零分配：请求对象、应答通道、每次执行派生 Handler `ctx` 都要分配。

**为保持精简，刻意没有做的事**

- **不为 `ctx` 到期注册回调**：`Done()` 不会自动到期，见 6.6。
- **不清理队列里已放弃的请求**：`ctx` 已结束的请求要等服务者取到时才被跳过，在此之前仍占着队列名额。服务者取到它时只做一次 `ctx.Err()` 检查，几乎没有成本，所以只有服务者全部卡住时才会堆积，而那时 `ErrOverloaded` 本来就是合理的。
- **不区分服务者退订和调用方取消**：见 6.7。
- **不清零 `Reply` 里的 `req` 和 `ctx`**：调用方持有 `Reply` 期间，参数引用的数据不会被回收，用完请丢弃 `Reply`。

**其他约束**

- **死锁风险**：任何调用环（Handler 同步 `Call` 自己所在的 Endpoint，或 A 调 B、B 又调 A）在服务者都忙时会互相等待，直到 `ctx` 到期。建议总是传带截止时间的 `ctx`。
- **没有默认超时的后果**：Handler 一直不返回，而调用方的 `ctx` 又不可取消（比如 `context.Background()`）时，调用方会一直等。
- **`maxLen` 的含义**与 Queue 相同：只统计等待中的请求，不含正在执行的，空闲服务者总是接收。
- **不引入全局状态**：没有全局待处理表，没有 `_INBOX` 之类的字符串地址，应答直接挂在请求对象上。

## 7. 约束对照

| 要求 | 实现 |
| --- | --- |
| Push 立即返回 | 只做入队和唤醒，不执行 Handler |
| 队列长度可配，超出丢弃，0 为无限 | `maxLen`：广播按订阅者，队列按整个队列 |
| 广播订阅者互不影响 | 每个订阅者独立队列，满了只丢自己的 |
| 内存有界（`maxLen > 0`） | 订阅者数 × `maxLen`，队列为 `maxLen` |
| 队列随机空闲 | `rand.IntN(len(idle))` |
| 全忙则存起来 | `queueState.pending` |
| 主题互不阻塞 | 每个主题独立锁，无全局状态 |
| 无订阅者则丢弃 | `publish` 检查订阅者 / 消费者 |
| 一个主题不能既是广播又是队列 | `NewTopic` / `NewQueue` 是两个类型，同 subject 混用时 `declare` panic |
| RPC 请求不会因为没有服务者而挂起 | 无服务者、队列满、最后服务者退订都会让 `Reply` 立刻以错误完成；Handler 不返回且 `ctx` 不可取消时仍会一直等（6.11） |
| RPC 调用方可异步使用 | `CallAsync` 立即返回，`Call` 只是同步封装 |
| RPC 一个等待者超时不影响别人 | `Wait` 只返回自己的 `ctx.Err()`，不改变调用（6.6） |
| RPC 实现精简 | 复用队列，只多一个 `reject` 钩子和一个 `endpoint.go` |
