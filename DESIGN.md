# 设计示意图

图使用 Mermaid，GitHub 和 Kiro 预览可直接渲染。

## 1. 整体结构

进程级单例，每个主题完全独立，有自己的锁。一个主题要么是广播（`NewTopic`），要么是队列（`NewQueue`），声明时固定。

```mermaid
flowchart LR
    P1([Publisher]) -->|"Publish: 追加后立即返回"| TA
    P2([Publisher]) -->|"Publish: 立即返回"| TB

    subgraph TA["Topic order.created (广播, 独立锁)"]
        direction TB
        LOG["广播日志<br/>(一份, 所有订阅者共享)"]
        LOG -. "水位 A" .-> A["订阅者 A<br/>goroutine"]
        LOG -. "水位 B" .-> B["订阅者 B<br/>goroutine"]
        LOG -. "水位 C" .-> C["订阅者 C<br/>goroutine"]
    end

    subgraph TB["Queue task.email (队列, 独立锁)"]
        direction TB
        GQ["待处理队列 + 空闲消费者表"]
        GQ --> M1["消费者 1"]
        GQ --> M2["消费者 2"]
    end
```

## 2. 广播：日志加水位

```mermaid
flowchart TD
    Pub([Publish v]) --> Lock["持主题锁"]
    Lock --> Has{"有广播订阅者?"}
    Has -- 否 --> Disc["丢弃, Discarded+1"]
    Has -- 是 --> Push["v 追加到日志末尾"]
    Push --> Wake["唤醒处于空闲的订阅者"]
    Wake --> Ret(["解锁并返回"])
```

订阅者循环（每个订阅者一个 goroutine）：

```mermaid
flowchart TD
    S([开始]) --> L["持锁"]
    L --> R{"已退订?"}
    R -- 是 --> X([退出])
    R -- 否 --> Q{"水位 < 日志末尾?"}
    Q -- 是 --> T["取走 log[水位], 水位+1"]
    T --> Trim["若取走的是最旧一条: 释放所有人都已取走的前缀"]
    Trim --> U["解锁"] --> H["执行 Handler (锁外)"] --> L
    Q -- 否 --> I["标记空闲, 解锁, 等待唤醒"] --> L
```

示例：A 每秒 100 条，B 50 条，C 20 条，1 秒内发布 50 条。

```mermaid
gantt
    title 1 秒内发布 50 条后各订阅者的消费进度
    dateFormat X
    axisFormat %s
    section A (100/s)
    消费 50 条 :a1, 0, 500
    空闲 :done, a2, 500, 2500
    section B (50/s)
    消费 50 条 :b1, 0, 1000
    空闲 :done, b2, 1000, 2500
    section C (20/s)
    消费 50 条 :crit, c1, 0, 2500
```

日志只保留最慢订阅者（C）尚未取走的部分，C 追平后全部释放。

## 3. 队列：随机空闲，全忙则排队

```mermaid
flowchart TD
    Pub([Publish v]) --> Lock["持主题锁"]
    Lock --> Has{"有消费者?"}
    Has -- 否 --> Disc["丢弃, Discarded+1"]
    Has -- 是 --> Idle{"有空闲消费者?"}
    Idle -- 是 --> Pick["随机选 1 个空闲消费者, 从空闲表移除"]
    Pick --> Hand["v 放入它的交接槽, 唤醒它"]
    Idle -- 否 --> Pend["v 追加到待处理队列"]
    Hand --> Ret(["解锁并返回"])
    Pend --> Ret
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

不变量：待处理队列非空时，空闲表一定为空。

## 4. 主题隔离

```mermaid
flowchart LR
    subgraph A["Topic A"]
        MA["mu"] --- SA["日志 / 订阅者"]
    end
    subgraph B["Topic B"]
        MB["mu"] --- SB["待处理队列 / 消费者"]
    end
    PA([Publish A]) --> MA
    PB([Publish B]) --> MB
```

- `Topic[T]` 和 `Queue[T]` 直接持有自己的状态指针，Publish 不经过任何全局表或全局锁。
- 锁只在 O(1) 或 O(订阅者数) 的更新期间持有，不在 Handler 执行期间持有。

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
| 广播订阅者 | 丢弃它尚未取走的积压，重新计算日志可释放的前缀 |
| 队列消费者 | 已分配但未开始的消息重新分发给其他消费者；待处理队列留给其他消费者 |
| 最后一个队列消费者 | 待处理队列整体丢弃 |

## 6. 约束对照

| 要求 | 实现 |
| --- | --- |
| Push 立即返回 | 只做追加和唤醒，不执行 Handler |
| 消息不丢 | 日志和待处理队列无上限 |
| 每个订阅者记录自己的水位 | `bsub.next` |
| 全部消费后移除 | `trimLocked` 释放最小水位之前的消息 |
| 队列随机空闲 | `rand.IntN(len(idle))` |
| 全忙则存起来 | `queueState.pending` |
| 主题互不阻塞 | 每个主题独立锁，无全局状态 |
| 无订阅者则丢弃 | `publish` 检查订阅者 / 消费者 |
| 一个主题不能既是广播又是队列 | `NewTopic` / `NewQueue` 是两个类型，同 subject 混用时 `declare` panic |
