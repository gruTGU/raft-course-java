# 93 Java 并发特性总览与 InterruptedException 处理

> 适用对象：正在写 `raft/Raft.java`、`kvraft/`、`shardctrler/`、`shardkv/` 的同学。
> 前置阅读：[S2-日志复制.md](S2-日志复制.md) §4。

本文件分两部分：① 项目里到底用了哪些 Java 并发特性；② `InterruptedException` 的原理与处理规范。
按功能模块的细分见 [94-按模块的并发特性.md](94-按模块的并发特性.md)。

---

## 一、项目中实际用到的并发特性

| 特性 | 用在哪 | 为什么用它 | 对应 Go 的什么 |
| --- | --- | --- | --- |
| `Executors.newCachedThreadPool` + daemon 线程 | `Tasks.POOL`（所有 RPC 发送任务） | 每轮心跳会给每个 peer 起一个任务，池化避免几千个线程 | `go f()` |
| `new Thread(...)` + `interrupt()` | `Tasks.spawnLoop`（election / application / replication ticker，applyTask，shardkv 的 3 个 task） | 长循环需要能被 `kill()` 干净地终止 | goroutine + `killed()` 轮询 |
| `synchronized`（方法 / 代码块） | `Raft` 全部状态、`KVServer.mu`、`Ctrler.mu`、`ShardKV.mu`、`Persister.lock`、`Log.OUT` | 互斥 + 内存可见性（happens-before） | `sync.Mutex` |
| `wait()` / `notifyAll()` | `Raft.applicationTicker` 等待"有可提交条目/待装快照"；`kill()` 唤醒它 | 条件变量的"谓词等待"，等待时释放锁 | `sync.Cond` |
| `BlockingQueue<ApplyMsg>` | Raft → 服务层的 apply 通道 | 阻塞式"channel"，但可超时、可中断 | `chan ApplyMsg` |
| `LinkedBlockingQueue(1)` + `offer()` | `notifyChans[index]` | **容量 1 + 非阻塞投递**：没人接就丢弃，绝不阻塞 apply 循环 | 带缓冲 1 的 channel |
| `ArrayBlockingQueue` + `poll(timeout)` | `Network.call` 等 RPC 回包 | 等待有上限、可被中断 | `<-req.replyCh` |
| `ScheduledExecutorService` | 假网络的延迟回复（乱序 200~2200ms、断连 0~7s） | 定时任务不占用调用线程 | `time.AfterFunc` |
| `FutureTask` + `get(100ms)` | `Network.processReq` 边等 handler 边检查"服务是否被杀" | 模仿 Go 的 `select { case reply / case <-time.After(100ms) }` | `select` |
| `AtomicBoolean` / `AtomicInteger` / `AtomicLong` | `dead`、RPC 计数/字节数、选举票数、测试 seq | 无锁计数 + 可见性 | `atomic.LoadInt32` |
| `volatile` | `Network.done`、`RaftTestConfig.finished` | 一个线程改、多个线程读的标志位 | volatile 读 |
| `CopyOnWriteArrayList` | `Raft.loops`（记录 ticker 线程） | 只增不改、`kill()` 时遍历 | slice + 遍历 |
| `Thread.join(timeout)` | `ShardKV` 迁移/GC 等待组内 worker 收敛 | 有界等待，防止任务卡死拖垮整个流程 | `sync.WaitGroup` |
| `ThreadLocalRandom` | 选举超时、丢包判定 | 避免共享 `Random` 的 CAS 竞争 | `math/rand` |
| `RejectedExecutionException` 处理 | `Network` 在 `cleanup()` 后仍可能收到提交 | 池关闭后优雅降级为"RPC 失败" | — |

### 三个"替身"模式（可以当模板抄）

```java
// ① go f() 的替身：短任务
public static void run(Runnable r) { POOL.execute(r); }

// ② 可中断的长循环
public static Thread spawnLoop(String name, Runnable r) {
    Thread t = new Thread(r, name);
    t.setDaemon(true);          // 让 JVM 能退出
    t.start();
    return t;
}
// kill() 里：for (Thread t : loops) t.interrupt();

// ③ channel 的替身（带取消）
while (!killed()) {
    try {
        if (applyCh.offer(msg, 50, TimeUnit.MILLISECONDS)) return true;  // 有界等待 + 可中断
    } catch (InterruptedException e) { return false; }
}
```

---

## ch总表（6 个通道）

| #    | 通道                 | 创建处                  | 类型 / 容量                      | 生产者                           | 消费者                 |
| :--- | :------------------- | :---------------------- | :------------------------------- | :------------------------------- | :--------------------- |
| 1    | `Network.endCh`      | `Network` 构造          | `ArrayBlockingQueue` / **65536** | 任意调用方（`call` 里 `put`）    | `labrpc-dispatch` 线程 |
| 2    | `Req.replyCh`        | 每次 `call`             | `ArrayBlockingQueue` / **1**     | `deliver` / `replyNow` / `timer` | 发起 `call` 的那条线程 |
| 3    | **`applyCh`**        | 每个服务端构造          | `LinkedBlockingQueue` / **无界** | Raft 的 `applicationTicker`      | 服务层 `applyTask`     |
| 4    | `notifyChans[index]` | 每次请求                | `LinkedBlockingQueue` / **1**    | 服务层 `applyTask`               | 等待结果的 RPC 线程    |
| 5    | 测试用 `applyCh`     | `RaftTestConfig.start1` | `LinkedBlockingQueue` / 无界     | 被测 Raft                        | `applier` 校验线程     |
| 6    | 无（对照项）         | —                       | `CountDownLatch`（不是队列）     | 各并发客户端                     | 测试主线程             |

`notifyChans` 在三处各有一份（`KVServer` / `ShardCtrler` / `ShardKV`），结构完全一致。



## 二、`InterruptedException` 的原理

### 2.1 中断是"协作式取消"，不是异常

`Thread.interrupt()` **不打断正在跑的计算**，它只做两件事：

1. 置位该线程的**中断状态**（一个 boolean）；
2. 如果该线程正阻塞在**可中断的阻塞点**上，就让它抛 `InterruptedException` 并**清除中断状态**。

本项目用到、可中断的阻塞点：`Object.wait()`、`Thread.sleep()`、`Thread.join()`、
`BlockingQueue.take/put/poll/offer(timeout)`、`Future.get(timeout)`、`ExecutorService.shutdownNow()` 打断 worker。

**不可中断**的：`synchronized` 抢锁、CPU 计算、`Thread.stop`（已废弃）、普通 I/O。所以：

```java
// 纯计算里的 interrupt() 只是"意思一下"，必须自己查标志
while (!killed()) { ...compute... }        // Raft 每个 ticker 都是这个写法
```

### 2.2 为什么 `wait()` 抛异常前还要重新抢锁

`wait()` 的语义是"原子地释放锁并挂起"。被唤醒/被中断时，JVM 必须**先重新获得 monitor**
才能从 `wait()` 返回（或抛出 IE）。后果：

> 如果别的线程长期占着这把锁，被中断的线程会**卡在"抢锁"阶段**，IE 迟迟不抛出。

所以 `Raft.kill()` 的顺序是：

```java
public void kill() {
    dead.set(true);
    synchronized (this) { notifyAll(); }   // ① 先唤醒，让它有机会释放/重入锁
    for (Thread t : loops) t.interrupt();  // ② 再打断阻塞点
}
```

只 `interrupt()` 而不 `notifyAll()` 也能醒（`wait` 是可中断阻塞点），
但仍会与正在 `synchronized` 的 RPC handler 抢锁，退出延迟不可控。

### 2.3 中断状态会被清掉 —— 两套 API 的区别

| API | 作用 | 副作用 |
| --- | --- | --- |
| `Thread.currentThread().isInterrupted()` | 读状态 | 不清除 |
| `Thread.interrupted()` | 读**并清除**状态 | 清除 |
| `catch (InterruptedException e)` | 捕获 | **状态已被清除** |

这就是为什么"捕获后继续跑"是危险的：中断状态没了，上层再也无法知道"该停了"。

---

## 三、本项目里的三种处理策略

### 策略 A：长循环 → 捕获后**直接退出**

```java
// Raft.applicationTicker / KVServer.applyTask / ShardKV.applyTask
ApplyMsg msg;
try {
    msg = applyCh.take();
} catch (InterruptedException e) {
    return;                 // 收到 kill 信号，立刻结束，绝不再处理状态
}
```

理由：这些循环的生命周期 = 对象生命周期。`kill()` 之后**任何继续执行都是 bug**
（会改一个已被判定死亡的对象，或污染下一个测试用例）。

### 策略 B：短任务 → 恢复中断标志 + 返回失败

```java
// Network.call：等待 RPC 回包
try {
    rep = req.replyCh.poll(60, TimeUnit.SECONDS);
} catch (InterruptedException e) {
    Thread.currentThread().interrupt();   // ★ 恢复标志，把"我被中断了"传给上层
    return false;                          // 对调用方而言等价于"丢包"
}
```

理由：这是**任务**而不是**线程**（跑在共享池里）。若吞掉中断，池里的这个 worker 会带着
"已被中断"的事实丢失信息；恢复标志后，池的关闭流程仍能感知到它。

### 策略 C：可放弃的等待 → 静默返回 false

```java
// Tasks.sleepQuietly
try { Thread.sleep(ms); return true; }
catch (InterruptedException e) { Thread.currentThread().interrupt(); return false; }
```

调用方（各 ticker）统一写成：

```java
if (!Tasks.sleepQuietly(REPLICATE_INTERVAL_MS)) return;   // 被打断就退出循环
```

---

## 四、10 条注意事项（含本实现已知的可改进点）

| # | 事项 | 说明 |
| --- | --- | --- |
| 1 | **绝不写空 catch** | `catch (InterruptedException e) {}` 会永久丢失取消信号 → 线程变"幽灵线程"，下一个测试用例莫名失败 |
| 2 | 不能抛就**恢复标志** | `Thread.currentThread().interrupt()`，让上层还能看到 |
| 3 | 分清"退出"与"继续" | 被 interrupt 后如果还要做事，先判断业务状态（`killed()`），而不是盲目 `continue` |
| 4 | **中断不能替代状态标志** | 纯计算循环里 interrupt 无效，必须 `while (!dead.get())`；本项目两者都用 |
| 5 | 不要在 `synchronized` 里做阻塞调用 | 否则一个 7s 的假网络延迟会卡死整个副本；所有 `peer.call` 都在锁外 |
| 6 | `wait()` 只能持锁调用 | 否则 `IllegalMonitorStateException`；`synchronized` 会自动释放锁 |
| 7 | **`wait()` 用 `while` 而不是 `if`** | 防虚假唤醒。⚠️ 本实现 `applicationTicker` 用的是 `if`，靠"醒来无活可干就空转一圈"兜住；严格写法应是 `while` |
| 8 | 优先 `notifyAll()` | 本项目每个 Raft 只有 1 个等待者，`notify()` 也够；`notifyAll()` 更不容易写错 |
| 9 | 线程池关闭后要处理 `RejectedExecutionException` | `Network.cleanup()` 之后仍有 RPC 提交 → 捕获并当作"RPC 失败"返回 |
| 10 | `FutureTask.cancel(true)` 会把中断打进 handler | `Network` 发现服务被杀时会 `cancel(true)`；因此 **RPC handler 里也不能吞 InterruptedException** |

### 补充两点 Java 特有语义

- **`synchronized` 可重入，Go 的 `Mutex` 不可**：`startElection` 可以在持锁状态下直接调用，
  但正因如此，容易忘记"这段其实已经在锁里"，从而在锁内做了阻塞调用。
- **`interrupt` 不会传播到 `applyCh` 的另一端**：`BlockingQueue` 没有 Go 的 `close(chan)` 语义，
  我们靠 `dead` 标志 + `offer(timeout)` 循环退出，而不是"关闭队列"。

---

## 五、自检清单（写/审 Raft 代码时用）

- [ ] 每个 `while (true)` 循环都有 `killed()` 条件，且阻塞调用带超时或可中断
- [ ] `kill()` = 置标志 + `notifyAll()` + `interrupt()` 三件套，缺一不可
- [ ] 每个 `catch (InterruptedException)` 要么 `return`，要么 `Thread.currentThread().interrupt()`
- [ ] 没有任何 `synchronized` 块里出现 `peer.call(...)` / `applyCh.put(...)` / `sleep`
- [ ] `wait()` 外层是 `synchronized (this)`，且用 `while` 包住谓词
- [ ] 线程都设了 `daemon`，且**起了名字**（`jstack` 里能一眼看出来）
- [ ] 共享计数器用 `Atomic*`，共享标志用 `volatile`
- [ ] `ExecutorService` 有 `shutdownNow()`，且提交侧处理 `RejectedExecutionException`

---

延伸阅读：[93-interrupt机制.md](93-interrupt机制.md)（为什么要引入 interrupt、常见用途与反模式）、
[94-按模块的并发特性.md](94-按模块的并发特性.md)（按 Raft/KV/配置中心/分片 KV 逐模块拆解）。