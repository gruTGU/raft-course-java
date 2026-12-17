# 90 RPC 模拟层与测试框架源码导读（含并发案例与练习）

> **定位**：在动手写 Raft 之前，先读懂"这个实验的舞台"。
> labrpc 和测试框架既是你要依赖的基础设施，也是**全项目并发编程最集中的地方**——
> 把它们的并发设计讲透，后面 Raft/kvraft/shardkv 的所有线程、锁、队列、取消就都有了参照物。
>
> 前置：[S0-环境与骨架.md](S0-环境与骨架.md)。相关：[92-Java并发特性总览.md](92-Java并发特性总览.md)、
> [94-按模块的并发特性.md](94-按模块的并发特性.md)。
> 想先看"教科书 RPC 十步 ↔ 本项目代码"的映射，可先读 [96-RPC四层与十步对应.md](96-RPC四层与十步对应.md)。
>
> 建议课时：**2 学时导读 + 2 学时实验**。

---

## 第一部分 你要读的四个文件

| 文件 | 行数量级 | 读完你应该能回答 |
| --- | --- | --- |
| `common/src/course/labrpc/Network.java` | ~330 | 一次 `Call` 从发到收经过几条线程？丢包/延迟/乱序分别在哪一行注入？ |
| `common/src/course/labrpc/Server.java` + `Copy.java` | ~120 | handler 在哪个线程执行？为什么不持锁？reply 怎么回到调用方？ |
| `common/src/course/labgob/LabGob.java` + `labstore/Persister.java` | ~150 | 为什么参数要"过网线"？为什么 raftstate 和 snapshot 必须一次 `save`？ |
| `common/src/course/test/{T,Runner}.java` | ~230 | 用例怎么被发现？工作线程里的断言为什么不会让用例失败？ |

---

## 第二部分 labrpc：一个"会丢包、会延迟、会断网"的假网络

### 2.1 对外只有四个动作

```java
Network net = new Network();
ClientEnd end = net.makeEnd("end-0");          // ① 建端点（默认 disabled！）
Server  srv = net.makeServer();
srv.addService("Raft", raftInstance);          // ② 挂服务：按名字派发
net.addServer("0", srv);                       // ③ 注册服务端
net.connect("end-0", "0");                     // ④ 连线
net.enable("end-0", true);                     // ⑤ 放行（忘了这步 → 永远 false）
boolean ok = end.call("Raft.AppendEntries", args, reply);
```

**五个动作的顺序有陷阱**：`makeEnd` 之后端点处于 **disabled** 状态，
必须 `enable(name, true)` 才能通信。这是新生最常踩的第一个坑。

### 2.2 一次 `Call` 的完整路径（含线程归属）

```
调用方线程（Raft ticker / 服务 handler / Clerk）
 │  end.call("Svc.Method", args, reply)
 ▼
Network.call
 │ ① LabGob.encode(args)            → byte[]（"过网线"）
 │ ② count.incrementAndGet()        → AtomicInteger
 │ ③ endCh.put(req)                 → ArrayBlockingQueue(65536)，满了会阻塞（背压）
 │ ④ replyCh.poll(60, SECONDS)      ← ★ 唯一的阻塞点
 ▼
  ……（另一个线程接力）……
 │
labrpc-dispatch（1 条常驻线程）
 │ endCh.poll(50ms) → workers.execute(processReq)
 ▼
labrpc-worker（缓存池）
 │ processReq:
 │   ① 锁内复制拓扑快照（enabled / connections / servers / reliable / reordering）
 │   ② 不可达 → timer.schedule(replyNow(false), 0~7s)
 │   ③ unreliable: sleep(0~26ms) + 10% 丢请求（replyNow(false) 立即返回）
 │   ④ FutureTask(() -> server.dispatch(...)) → workers.execute
 │   ⑤ 轮询 task.get(100ms)：同时检查"服务是否已被 deleteServer"
 │   ⑥ 编码 reply、累计字节数
 │   ⑦ 10% 丢回复 / 60% 延迟 200~2200ms（timer.schedule）
 │   ⑧ deliver：解码 reply → replyCh.offer({true, reply})
 ▼
调用方线程从 poll 返回 → Copy.fieldsInto(reply, 你的 reply 对象)
```

### 2.3 三条语义（**这是整个实验的正确性前提**）

| # | 语义 | 代码证据 | 对上层的要求 |
| --- | --- | --- | --- |
| S1 | **回复可能丢，但 handler 可能已经执行过** | ⑦ 丢弃回复前，④ 的 handler 早已返回 | 操作必须**幂等**（`(clientId, seqId)` 去重） |
| S2 | **回复可能乱序到达** | ⑦ 随机延迟 200~2200ms + 每次请求独立线程 | 回包必须校验**上下文**（`contextLostLocked`） |
| S3 | **一次 Call 至多收到一次结果** | `replyCh` 容量 1 + `offer` | 不能用"收两次"来表达状态 |

### 2.4 故障注入开关

| 开关 | 效果 | 用来测什么 |
| --- | --- | --- |
| `setReliable(false)` | 请求 10% 丢、回复 10% 丢、请求先延迟 0~26ms | 重试与幂等 |
| `setLongReordering(true)` | 60% 的回复延迟 200~2200ms | 乱序容忍（`nextIndex` 只减不增、`contextLost`） |
| `setLongDelays(true)` | 断连时的失败回复最多延迟 7s | "调用方是不是在锁里同步阻塞" |
| `enable(name,false)` / `enableServer(name,false)` | 断连 | 分区、单机下线 |
| `deleteServer(name)` | 服务消失 | 崩溃（正在处理的 RPC 立即判死） |

---

### 2.5 四种"跑代码的地方"，以及一次 RPC 跨越几条线程

读代码时最容易混的是这四类线程 —— 它们**不是同一层的东西**：

| 名字 | 是什么 | 一句话 |
| --- | --- | --- |
| `spawnLoop` | **裸 `Thread`** | 给"**永久循环**"用的：与对象同生共死，需要被精确 `interrupt` |
| `task-N` | 全局 `Tasks.POOL`（cached 池） | 给"**一次 RPC 的调用侧**"用的：等价于 `go f()` |
| `labrpc-worker` | 每个 `Network` 一个 cached 池 | 给"**服务端处理一次请求**"用的：扮演"被调方的线程" |
| `labrpc-timer` | 每个 `Network` 一个 scheduled 池（2 条） | 给"**延迟执行**"用的：模拟网络延迟/丢失的晚到 |

| 维度 | `spawnLoop` | `task-N` | `labrpc-worker` | `labrpc-timer` |
| --- | --- | --- | --- | --- |
| 谁创建 | `Raft`/`ShardKV`/`KVServer` 构造 | 任意处 `Tasks.run(...)` | dispatcher 提交 `processReq`；`processReq` 再提交 handler | `deliver` / `failLater` |
| 干什么 | ticker、apply 循环 | 发一次 RPC 并等回包 | 处理一次请求：拓扑检查→丢包→跑 handler→编码→投递 | 到点执行一次投递 |
| 生命周期 | 对象生命周期（长） | 毫秒 | 毫秒~秒 | 到期即结束 |
| 能否单独 `interrupt` | ✅ 有 `Thread` 句柄 | ❌ 只能 `cancel`/`shutdownNow` | ❌ | ❌ |
| 阻塞在哪 | `sleep` / `wait` / `take` / `join` | `replyCh.poll(60s)` | `FutureTask.get(100ms)` + handler 内部 | **不阻塞**（只 `offer`） |
| 关闭方式 | `kill()` → `interrupt()` | 进程级、永不关 | `cleanup()` → `shutdownNow()` | 同左 |
| `jstack` 里的名字 | `raft-0-election` | `task-1234` | `labrpc-worker` | `labrpc-timer` |

**一次心跳到底跨几条线程？**（S0 当选 leader，给 S1 发 `AppendEntries`）

```
① raft-0-replicate-T7   （spawnLoop）    startReplication：构造 args，Tasks.run(...)
        │
② task-1234             （Tasks.POOL）   replicateToPeer：call(...) → 阻塞在 replyCh.poll(60s)
        │  endCh.put(req)
        ▼
③ labrpc-dispatch       （spawnLoop）    从 endCh 取 req → workers.execute(processReq)
        │
④ labrpc-worker #1      （workers）      processReq：拓扑检查 / 丢包 / 提交 handler
        │  workers.execute(FutureTask)
        ▼
⑤ labrpc-worker #2      （workers）      执行 Raft.AppendEntries（S1 的副本，拿 S1 的 Raft 锁）
        │  返回 reply → ④ 编码 → （可能被 delay）→ replyCh.offer
        ▼
② task-1234 被唤醒 → 拿 S0 的 Raft 锁 → 更新 matchIndex / commitIndex
```

**一条心跳 ≈ 5 条线程、3 个池/循环协作**。这也解释了本实验的两条纪律：
"每个阻塞点都必须可取消"、"锁内不能做阻塞调用"——否则任意一环卡住，整条链路就废了。


---

## 第三部分 测试框架：三件套

### 3.1 `T`：极简断言

```java
t.check(cond, "fmt", args...);        // 失败抛 AssertionError → 用例失败
t.fatal("fmt", args...);              // 同上，语义上表示"无法继续"
t.checkThreadSafe(cond, ...);         // ★ 工作线程里用：记录失败但不抛
t.log(...);  t.sleep(ms);
```

**为什么要有 `checkThreadSafe`**：Java 里工作线程抛出的 `AssertionError` **不会**让主线程的测试失败
（对应 Go 的 `t.Fatalf` 在 goroutine 里会终止整个测试）。这是 Java 移植版的第一个"语义差"。

### 3.2 `Runner`：用例发现与统计

```bash
./run-tests.sh lab raft PartA -n 5 -p 4 -t 120 -v
```

- 通过反射找 `public static void testXxx(T t)`；
- `-n` 重复次数（抓偶发）、`-p` 并发用例数、`-t` 单例超时、`-v` 打印栈；
- 每个用例在池里跑，主线程 `future.get(timeout)` 兜住"卡死"。

### 3.3 `RaftTestConfig`：Raft 的"进程管理器"

这是全项目最像"操作系统"的一段代码，四个动作必须读懂：

```java
start1(i)   // 为 i 建【新一代码】的 ClientEnd 名 + 复制 persister + new Raft + 起 applier 线程 + 注册 server
crash1(i)   // disconnect(i) → deleteServer(i) → copy persister → kill() → rafts[i]=null
connect(i)  // 把 i 的出入 end 全部 enable
disconnect(i) // 把 i 的出入 end 全部 disable
```

三个精妙之处：

| 细节 | 为什么 |
| --- | --- |
| `start1` **每次重新生成 end 名字** | 旧实例的 `ClientEnd` 立刻失效，模拟"进程被杀后端口不再属于它" |
| `crash1` 里 **copy persister** | 旧实例可能还在往老 persister 写；新实例必须拿到"崩溃那一刻的磁盘内容" |
| `crash1` 的顺序 `disconnect → deleteServer → copy → kill` | 保证不会出现"客户端拿到成功回复，但数据写进了旧 persister" |

### 3.4 两条"验收线程"

```java
applier(i, applyCh)      // 检查：同一 index 上不同副本提交的命令必须相同
applierSnap(i, applyCh)  // 额外：apply 必须严格连续；每 10 条自动做一次快照
```

> **它们本身就是并发代码**：跑在独立线程里、共享 `logs`/`lastApplied`、用 `volatile finished` 退出。
> 读它们时请顺带体会"为什么所有对 `logs` 的访问都要 `synchronized (logs)`"。

---

## 第四部分 并发案例（8 个必须讲透的点）

> 每个案例都给"代码 → 为什么 → 去掉会怎样"。**这 8 点几乎覆盖了整个项目的并发设计**。

### 案例 1：单派发线程 + worker 池（生产者/消费者）

```java
// 1 条线程从队列取，交给池执行
dispatcher = Tasks.spawnLoop("labrpc-dispatch", () -> {
    while (!done) {
        Req req = endCh.poll(50, MILLISECONDS);
        if (req == null) continue;
        workers.execute(() -> processReq(req));
    }
});
```

- **为什么**：`Call` 的调用方可能成百上千，但"投递顺序"只需一条线程维护；
  真正干活（可能阻塞）的放在池里。
- **去掉会怎样**：在 `call()` 里直接处理请求 → 调用方线程被 handler 的执行时间绑架，
  Raft 的 ticker 会被单个慢 handler 卡住。

### 案例 2：每请求私有 `replyCh(1)` + `poll(timeout)`

```java
Object[] rep = req.replyCh.poll(60, TimeUnit.SECONDS);   // 调用方线程阻塞在这里
...
req.replyCh.offer(new Object[]{true, reply});            // 任意线程投递
```

- **为什么容量 1 + `offer`**：调用方可能已超时离开（虽然 60s 很长，但 `shutdownNow` 会打断它）；
  用 `put` 会让投递方永久阻塞。
- **去掉会怎样**：所有请求共用一个全局队列 → 结果串号（A 收到 B 的回复）；
  用无缓冲 `put` → 没人收时投递线程卡死。

### 案例 3：`FutureTask` + `get(100ms)` 轮询代替 `select`

```java
FutureTask<Object> task = new FutureTask<>(() -> dispatch(server, req));
workers.execute(task);
while (true) {
    try { replyObj = task.get(100, MILLISECONDS); ok = true; break; }
    catch (TimeoutException te) {
        if (isServerDead(endName, serverName, server)) { task.cancel(true); break; }
    }
}
```

- **为什么**：Go 里可以 `select { case reply: case <-time.After(100ms): }`，
  Java 没有"同时等多件事"的原语，所以用"带超时的 get + 轮询另一个条件"模拟。
- **注意 `cancel(true)`**：它会向 handler 线程发送 **interrupt**——所以 handler 里不能吞 `InterruptedException`。

### 案例 4：`ScheduledExecutorService` 做延迟（不要用 `sleep`）

```java
timer.schedule(() -> deliver(req, repBytes), ms, MILLISECONDS);   // 乱序/延迟回复
timer.schedule(() -> replyNow(req, false), delay, MILLISECONDS);  // 断连失败回复
```

- **为什么**：用 `Thread.sleep` 会占住一个 worker 线程；延迟回复可能有成百上千个。
- **去掉会怎样**：`longDelays` 测试下 worker 池被打满 → 其它请求排队 → 测试超时。

### 案例 5：拓扑锁只保护"快照"，handler 在锁外执行

```java
synchronized (lock) {                     // 只复制几个字段
    enabledNow = enabled.get(req.endName);
    serverName = connections.get(req.endName);
    server = servers.get(serverName);
    rel = reliable; reorder = longReordering;
}                                          // 立刻释放
...
m.invoke(svc, args, reply);                // ★ 完全不持 labrpc 的锁
```

- **为什么**：handler 是用户代码，可能耗时长、可能再发起 RPC（嵌套）。
  持锁调用它 → 自锁。
- **验证**：`Server.dispatch` 里 `synchronized (services)` 只包住 `get`，`m.invoke` 在外面。

### 案例 6：`volatile done` + `shutdownNow()` + `RejectedExecutionException`

```java
public void cleanup() {
    done = true;              // 让新提交直接失败
    dispatcher.interrupt();   // 停派发循环
    timer.shutdownNow();      // 打断定时任务
    workers.shutdownNow();    // 打断 worker
}
```

提交侧必须兜住"池已关闭"：

```java
try { workers.execute(task); }
catch (RejectedExecutionException e) { replyNow(req, false); return; }
```

- **为什么**：`cleanup()` 之后仍可能有还没被 kill 的 Raft 在发心跳。
- **去掉会怎样**：`RejectedExecutionException` 抛到 Raft 的 ticker 线程里 → 线程静默死亡 → 用例莫名失败。

### 案例 7：原子计数与"不该用原子"的地方

| 数据 | 用什么 | 理由 |
| --- | --- | --- |
| `count` / `bytes` | `AtomicInteger` / `AtomicLong` | 多线程累加；`long` 非 volatile 写不保证原子 |
| `done` | `volatile boolean` | 单写多读 |
| `nextIndex[] / matchIndex[]` | **普通数组 + 一把锁** | 参与"多数派计算 + 提交判定"的**复合**操作，原子数组反而破坏不变量 |

### 案例 8：`Copy` 用反射回填 reply —— 一个隐藏的线程安全约定

```java
class Copy {
    static final Map<Class<?>, Field[]> CACHE = new ConcurrentHashMap<>();
    static void fieldsInto(Object src, Object dst) { /* 只拷 public 字段 */ }
}
```

- **为什么"回填"而不是"返回"**：Java 没有 out 参数，Go 的 `Call(name, &args, &reply)` 需要模拟。
- **隐含约定**：所有 RPC 的 Reply 类必须有 **public 无参构造 + public 非 final 字段**。
  写成 `private` 字段 → 反射拿不到 → **reply 永远是默认值，测试毫无线索地失败**。
- **为什么安全**：`fieldsInto` 在 `poll` 返回后、调用方线程上执行，
  `reply` 对象的构造发生在 worker 线程，二者之间由 `replyCh` 建立 happens-before。

---

## 第五部分 自测题（概念理解，30 分钟）

> 建议先不回看代码，作答后再对照文末"答案要点"。

**A. 语义**

1. `Call` 返回 `false` 的**四种**可能原因是什么？
2. 什么情况下 `Call` 返回 `true`，但服务端其实**没有**执行 handler？
3. 什么情况下 handler **已经执行**，但 `Call` 仍返回 `false`？这对上层提出什么要求？
4. 为什么 labrpc 要把参数 `encode` 后再 `decode`？如果直接传引用，哪些测试会失效？
5. `longReordering` 打开的 60% 延迟，具体在考验 Raft 的哪两处代码？

**B. 并发**

6. 一次 `Call` 一共涉及几条线程？分别是谁、在做什么、阻塞在哪？
7. `dispatcher` 只有一条线程，会不会成为瓶颈？为什么这样设计？
8. 为什么 `replyCh` 容量是 1，且投递用 `offer` 而不是 `put`？
9. `task.get(100ms)` 这个循环在等什么？为什么不用 `task.get()`？
10. `cleanup()` 里为什么需要 `RejectedExecutionException` 的兜底？
11. `count` 用 `AtomicInteger`，而 `matchIndex` 用普通数组，两者的区别是什么？
12. 如果把 `Network.lock` 的 `synchronized` 块扩大到包住 `m.invoke(...)`，会发生什么？

**C. 测试框架**

13. 为什么 `RaftTestConfig.start1` 每次都要生成**新的 end 名字**？
14. `crash1` 为什么要先 `copy()` persister，再 `kill()`？
15. 工作线程里的 `t.check` 为什么不能直接让用例失败？该怎么写？

---

## 第六部分 实验任务（含验收点）

> 每个任务都给出**改哪里 → 怎么验证 → 期望现象 → 思考题**。

### 动手之前先看两件事

**1）每个实验都有"前置阶段"**：实验要观察的现象，依赖于你已经实现到某一步。
没做完对应阶段就做实验，现象会变成"全都跑不通"，学不到东西。

| 实验 | 前置 | 改哪里 |
| --- | --- | --- |
| 1 方法统计 | S1（要能选出 leader） | `common/src` + `tests/src` |
| 2 `CompletableFuture` | S1 | `common/src` |
| 3 关闭去重 | **S5**（要有能跑的 kvraft） | `lab/src`（你的 KVServer） |
| 4 handler 变慢 | **S2**（要有 `AppendEntries` 心跳） | `lab/src`（你的 Raft） |
| 5 造一个死锁 | **S6**（要用到 `notifyChans`） | `lab/src`（你的 ShardCtrler） |
| 6 Runner 增强 | 无 | `common/src` |
| 7 虚拟时钟（选做） | 无（建议先完成 S4） | `common/src` |

**2）两类改动的影响范围不同**：

- 改 `common/src`（`labrpc` / `Runner` / `LabGob`）：**影响所有用例**（因为测试与你的实现共用它），
  改完必须重新 `./build.sh lab`；改坏了会让"本来能过的用例"一起变红 —— 记得留好回滚点。
- 改 `lab/src`（`Raft` / `KVServer` / `ShardCtrler`）：只影响你自己的实现。

> 建议每个实验前把要改的文件复制一份（或 `git commit`），做完再还原，
> 免得后面阶段被这次实验的改动拖累。

### 实验 1（★）给 labrpc 增加按方法统计

**目标**：理解"请求从哪条线程进、在哪条线程出"。
**前置**：S1（验收里要 `checkOneLeader`）。**改哪里**：`common/src` + `tests/src`。

**要做**：

```java
// Network 增加：
private final Map<String, AtomicInteger> methodCounts = new ConcurrentHashMap<>();
public int methodCount(String svcMeth) { ... }

// 在 processReq 成功派发前后各记录一次（想想该记"进入"还是"成功"）
```

**验收**：

```java
// 在 RaftTests 里临时加：
public static void testMethodStatsPartA(T t) {
    RaftTestConfig cfg = new RaftTestConfig(t, 3, false, false);
    try {
        cfg.checkOneLeader();
        t.check(cfg.net.methodCount("Raft.RequestVote") > 0, "没有投票 RPC");
        t.check(cfg.net.methodCount("Raft.AppendEntries") > 0, "没有心跳 RPC");
    } finally { cfg.cleanup(); }
}
```

```bash
./build.sh lab && ./run-tests.sh lab raft methodStats
```

**期望**：通过；`AppendEntries` 的次数远多于 `RequestVote`（心跳每 40ms 一次）。

**思考**：这些计数为什么要用 `ConcurrentHashMap<String, AtomicInteger>`，
而不是 `HashMap<String, Integer>`？（提示：`m = m + 1` 不是原子操作）

---

### 实验 2（★★）把 `replyCh` 换成 `CompletableFuture`

**目标**：体会"一次性会合"这个抽象可以用不同原语实现。
**前置**：S1（跑 `PartA`）/ S2（跑 `PartB`）。**改哪里**：`common/src/course/labrpc/Network.java`。

**要做**：把 `Req.replyCh`（`ArrayBlockingQueue<Object[]>`）换成
`CompletableFuture<Object>`；`deliver` 改成 `future.complete(reply)`；
`call` 改成 `future.get(60, SECONDS)`（注意超时要 `cancel`）。

**验收**：

```bash
./run-tests.sh lab raft PartA
./run-tests.sh lab raft PartB -n 2
```

**期望**：全部通过（语义等价），耗时基本不变。

**思考**：
1. 为什么 `CompletableFuture` 版本**仍然需要 `Copy.fieldsInto`**？
2. `future.complete()` 与 `offer()` 在"没人等"时的行为差别是什么？（一个返回值一个被丢弃）

---

### 实验 3（★★）亲手制造一次"重复执行"

**目标**：理解"回复丢失 → 客户端重试 → 重复执行"这条因果链。
**前置**：S5（要先有能跑的 kvraft）。**改哪里**：`lab/src/course/kvraft/KVServer.java`。

**要做**：把你在 S5 里写的去重判断**直接短路**（两处调用都会失效）：

```java
// lab/src/course/kvraft/KVServer.java —— 你自己实现的那个方法
private boolean requestDuplicatedLocked(long clientId, long seqId) {
    return false;      // ← 故意关掉去重（入口 + apply 两处检查都失效）
}
```

**验收**：

```bash
./run-tests.sh lab kvraft basic3A        # 期望：可能仍然通过（没有重试）
./run-tests.sh lab kvraft unreliable3A   # 期望：失败（丢包导致重试）
./run-tests.sh lab kvraft concurrent3A   # 期望：失败或偶发失败
```

**期望**：`unreliable3A` 的 `get(x)` 值与期望拼接串不符（多了一段）。

**思考**：
1. 为什么 `basic3A` 可能通过而 `unreliable3A` 失败？
2. 如果只想"少写一点代码"，能否只保留**入口**检查、去掉 **apply** 时的检查？
   设计一个能击穿它的场景（提示：leader 在 `start` 之后、返回之前失势）。

---

### 实验 4（★★）观察"handler 里的阻塞会拖垮整个副本"

**目标**：理解"RPC handler 与 ticker 共享同一把 Raft 锁"。
**前置**：S2（要先有 `AppendEntries` 心跳）。**改哪里**：`lab/src/course/raft/Raft.java`。

**要做**：

```java
// Raft.java 的 AppendEntries 开头
Thread.sleep(500);      // 故意慢
```

**验收**：

```bash
# 放到后台跑（-n 3 让它活得更久，方便抓线程栈）
VERBOSE=1 ./run-tests.sh lab raft PartA -n 3 > /tmp/slow.log 2>&1 &

# 用 jps 找 java 进程：比 pgrep 稳，不会命中 bash 包装进程
PID=$(jps -l | awk '/course.test.Runner/{print $1; exit}')
jstack "$PID" | grep -A 3 '"raft-0-election'
```

> `PID` 为空说明用例已经结束了 —— 加大 `-n`（或用 `-t 300` 放宽超时）再试。
> 抓完记得收掉后台进程：`kill "$PID"`。

**期望**：
- `raft-0-election` 处于 **BLOCKED**（在等 `Raft` 的 monitor）；
- 测试变慢，甚至 `reElection` 偶发失败；
- 日志里 term 增长变快（选举超时被拖长后重新选）。

**思考**：把这个 `sleep` 挪到 `applicationTicker` 的"锁外发送"之后，还会拖垮副本吗？为什么？

---

### 实验 5（★★）亲手造一个死锁

**目标**：验证"锁内不能等别人回信"这条纪律。
**前置**：S6（要用到 `notifyChans` 的 `poll`）。**改哪里**：`lab/src/course/shardctrler/ShardCtrler.java`。

**要做**：把你在 S6 里写的 `command()` 中那段"登记信箱 → `poll` → 注销"整体挪进 `synchronized (mu)`：

```java
synchronized (mu) {                      // ← 把 poll 包进锁里
    ch = notifyChans.computeIfAbsent(res.index, k -> new LinkedBlockingQueue<>(1));
    r = ch.poll(CLIENT_REQUEST_TIMEOUT_MS, TimeUnit.MILLISECONDS);   // ✗ 持锁等待
    notifyChans.remove(res.index);
}
```

**验收**：

```bash
./run-tests.sh lab shardctrler basic -t 60 > /tmp/dl.log 2>&1 &   # 期望：超时/卡住

PID=$(jps -l | awk '/course.test.Runner/{print $1; exit}')
jstack "$PID" | grep -A 4 '"ctrler-0-apply'

kill "$PID"     # 抓完就收掉，否则它会一直挂到超时
```

**期望**：`ctrler-0-apply` 停在 `notifyChans.computeIfAbsent`（等 `mu`），
而 RPC 线程持有 `mu` 在 `poll` —— **典型环形等待**。

**思考**：为什么这个环只会卡住 500ms 而不是永久死锁？
如果把客户端超时改成"无限等待"，会发生什么？
（提示：环里有一条边是由 `poll(500ms)` 的超时打断的）

---

### 实验 6（★★★）给 Runner 加 `--fail-fast` 与失败重放

**目标**：理解测试运行器本身的并发（`Future` + 超时 + 池）。
**前置**：无。**改哪里**：`common/src/course/test/Runner.java`。

**要做**：

1. 加 `--fail-fast`：任一用例失败 → 立刻 `pool.shutdownNow()` + `System.exit(1)`；
2. 加 `--only <name>`：只跑名字匹配的用例；
3. 打印"最慢的 3 个用例"。

**验收**：

```bash
./run-tests.sh lab raft all --fail-fast        # 期望：第一个失败即退出
./run-tests.sh lab raft all --only vote        # 期望：只跑名字含 vote 的用例
```

**思考**：`shutdownNow()` 之后，正在跑的用例会怎样？
如果它正在 `Raft` 的 `wait()` 里，会立刻退出吗？（提示：`wait` 需重新获锁才抛 IE）

---

### 实验 7（★★★，选做）把 `Network` 的延迟改成"虚拟时钟"

**目标**：进阶——把"真实 sleep"换成"可加速的调度"。
**前置**：无（建议先完成 S4，才有 `PartD` 可比）。**改哪里**：`common/src/course/labrpc/Network.java`。

**要做**：把 `timer.schedule(..., ms)` 换成一个"虚拟时间轮"：
所有延迟任务按虚拟时间排序，测试可以用 `net.advanceTime(ms)` 一次性推进。

**验收**：`PartD` 的用例总耗时明显下降，且结果不变。

**思考**：为什么"虚拟时钟"能保持语义？
它破坏了哪条现实假设（提示：真实世界里 CPU 执行也需要时间）？

---

## 第七部分 自测验收清单

| 任务 | 验证命令 | 判据 |
| --- | --- | --- |
| 1 方法统计 | `run-tests.sh lab raft methodStats` | 通过；两类 RPC 计数均 > 0 |
| 2 CompletableFuture | `run-tests.sh lab raft PartA` / `PartB -n 2` | 全绿 |
| 3 关闭去重 | `run-tests.sh lab kvraft unreliable3A` | **应失败**，且失败信息是"值多了一段" |
| 4 handler 慢 | 见实验 4 的 `jstack` | `raft-0-election` 为 BLOCKED |
| 5 死锁 | 见实验 5 的 `jstack` | `ctrler-0-apply` 等 `mu`，RPC 线程持 `mu` 在 `poll` |
| 6 Runner 增强 | `--fail-fast` / `--only` | 行为符合预期 |
| 7 虚拟时钟（选做） | `run-tests.sh lab raft PartD` | 通过且总耗时下降 |

**每个实验建议留下 5~10 行记录**（自己复盘用，也方便和同学讨论）：

1. 你改了什么（贴关键 diff）；
2. 观察到的现象（贴 `jstack` 片段 / 失败信息）；
3. 用一句话解释"为什么会这样"；
4. 如果要把这个坑写进 code review checklist，你会怎么写？

---

## 第八部分 自测题答案要点

**A. 语义**

1. ① 请求被丢（10%）② 回复被丢（10%）③ 对端被 `deleteServer`/`kill` ④ 链路被 `enable(...,false)` 断开（或 `longDelays` 延迟超时）⑤ handler 抛异常。
2. 请求在"投递后、执行前"被丢？——不会。**只有"回复被丢/对端在回包前死亡"** 才会出现
   "返回 true 但没执行"的镜像问题；`true` 一定代表 handler 返回过。
3. handler 执行完、回复被丢（或对端在回包前被 `deleteServer`）→ 返回 `false`。
   要求：**操作幂等**（`(clientId, seqId)` 去重）。
4. 为了模拟"过网线"：调用方与被调方不共享对象引用，避免"本地直接改对象"的假象。
   若传引用，`TestRPCBytes`（字节数）失效，且 Raft 的"回包乱序"测试会失去意义。
5. ① `nextIndex` 只减不增（防止迟到回包把它推回去）；② `contextLostLocked`（丢弃过期任期的回包）。

**B. 并发**

6. 三条以上：调用方线程（`poll` 阻塞）、`labrpc-dispatch`（取队列）、`labrpc-worker`（跑 `processReq`）、
   以及可能的 `labrpc-timer`（延迟投递）。
7. 不会——它只做"入队→交池"，几乎无计算；单线程保证投递顺序稳定（与原版 labrpc 的设计一致）。
8. 容量 1 表示"一次 Call 至多一个结果"；`offer` 非阻塞，等待方超时离开时不会把投递方卡住。
9. 在等 handler 返回；用 100ms 超时的 `get` 是为了**顺便检查"服务是否已被删除"**（模拟 Go 的 `select`）。
10. `cleanup()` 之后仍可能有未 kill 的 Raft 在提交任务；不兜住会抛到 ticker 线程里使其静默死亡。
11. `count` 是"单变量原子递增"；`matchIndex` 参与"多数派计算 + 提交判定"的**复合操作**，
    必须整体在锁内，用原子数组反而会破坏不变量。
12. 若锁包住 `m.invoke(...)`：handler 里再发 RPC（嵌套调用）会自锁；且慢 handler 会阻塞所有其它 RPC。

**C. 测试框架**

13. 让旧实例（已被 kill 但可能还有残留线程）的 `ClientEnd` 立即失效，模拟"进程重启后端口不再属于它"。
14. 旧实例可能还在向老 persister 写；先把内容复制出来，新实例才拿到"崩溃那一刻的磁盘状态"。
15. 工作线程抛异常只杀该线程，不会让主线程的用例失败 → 用 `t.checkThreadSafe(...)` 记录失败，
    主线程结束时统一检查 `t.failure()`。
