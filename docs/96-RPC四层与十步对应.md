# 98 RPC 四层框架与十个处理步骤的对应

> **用途**：把"教科书里的 RPC 十步流程"落到本项目的每一行代码上。
> 学生常见困惑是"我知道 RPC 要序列化、要网络、要分发，但在这个项目里到底哪一行是序列化？"
> 本文用 **Stub / 编解码 / 协议 / 传输** 四层 + **10 个步骤** 给出完整映射。
>
> 前置：[90-RPC与测试框架.md](90-RPC与测试框架.md)（labrpc 的行为与故障语义）。
> 复习：[92-Java并发特性总览.md](92-Java并发特性总览.md)、[94-按模块的并发特性.md](94-按模块的并发特性.md)。

---

## 一、四层定义与代码落点

```
┌────────────── 应用层（不属于 RPC 框架）──────────────┐
│  Raft.RequestVote / AppendEntries / InstallSnapshot   │
│  KVServer.Get / PutAppend；ShardCtrler.*；ShardKV.*    │
└───────────────────────▲──────────────────────────────┘
┌───────────────────────┴──── L1 代理/Stub ────────────┐
│ 客户端：ClientEnd.call("Svc.Method", args, reply)     │
│ 服务端：Server.dispatch 的"找方法"部分（skeleton）      │
└───────────────────────▲──────────────────────────────┘
┌───────────────────────┴──── L2 编解码 ───────────────┐
│ LabGob.encode / decode  ·  Copy.fieldsInto（回填）    │
└───────────────────────▲──────────────────────────────┘
┌───────────────────────┴──── L3 协议层 ───────────────┐
│ Req{endName, svcMeth, args[], replyCh}                │
│ 方法名路由 "Raft.AppendEntries" · 请求-响应关联         │
└───────────────────────▲──────────────────────────────┘
┌───────────────────────┴──── L4 传输层 ───────────────┐
│ endCh(队列) + dispatcher + workers                    │
│ 故障注入：10% 丢包 · timer 延迟/乱序 · enable/delete    │
└───────────────────────────────────────────────────────┘
```

> 注意：**服务实现（handler）在框架之外**。四层是"框架自己的分层"，
> 应用层只关心业务语义（幂等、日志提交、状态机）。

| 层 | 该做什么 | **不该做** | 本项目实现 | 真实系统 |
| --- | --- | --- | --- | --- |
| **L1 Stub** | 调用转发、参数封装、阻塞等待、结果返回 | 编解码、排队、业务逻辑 | `ClientEnd.call`；`Server.dispatch` 的方法定位 | 动态代理 / 代码生成 stub、skeleton |
| **L2 编解码** | 对象 ↔ 字节；字段校验；版本兼容 | 路由、重试、持锁 | `LabGob`（Java 序列化）+ `Copy.fieldsInto` | protobuf/Thrift/Avro + 压缩 |
| **L3 协议** | 消息结构、方法路由、请求-响应关联、（真实系统的）帧头/超时/压缩协商 | 搬运字节、业务语义 | `Req` + `"Svc.Method"` 字符串 + 每请求 `replyCh` | gRPC 的 HTTP/2 头帧、请求 ID、deadline、metadata |
| **L4 传输** | 把字节从 A 搬到 B；连接/队列管理；**故障注入** | 理解 `AppendEntries` 是什么 | `endCh` + dispatcher + workers + timer | TCP/QUIC、连接池、粘包拆包、限流 |

**一条重要的边界**：`ErrWrongLeader`、`ErrTimeout` 这类错误码**不是协议层的东西**——
labrpc 只搬运字节，它不知道 `err` 字段的含义。
它们是**应用层语义，靠 reply 的字段传回**。

---

## 二、十个步骤 × 四层 对应表（核心）

| # | 标准 RPC 步骤 | 所属层 | 本项目实现（代码） | 真实实现 | 差异 |
| --- | --- | --- | --- | --- | --- |
| 1 | 客户端调本地代理 | **L1** | `end.call("Raft.AppendEntries", args, reply)` | 动态代理 `stub.appendEntries(...)` | 手写字符串方法名 |
| 2 | 参数编组（marshal） | **L2** | `LabGob.encode(args)` | protobuf `toByteArray()` | Java 序列化，含类描述符 |
| 3 | 构造请求消息（方法名 + 请求 ID + 头） | **L3** | `new Req(endName, svcMeth, args, replyCh)` | header：method id、traceId、deadline、压缩位 | **无请求 ID、无 header**；`replyCh` 承担"关联"职责 |
| 4 | 发送（分帧 + 写出） | **L3 分帧 / L4 写出** | `endCh.put(req)`（有界 65536） | 帧长度前缀 + `socket.write` | 队列元素即完整消息，**无分帧** |
| 5 | 服务端接收 + 解帧 | **L4 收 / L3 解** | `dispatcher.poll(50ms)` → `workers.execute(processReq)` | `read` 出字节 → 按长度切帧 | 无半包/粘包问题 |
| 6 | 反序列化参数 | **L2** | `LabGob.decode(req.args)`（"过网线"语义） | `parseFrom(bytes)` | 同 #2 |
| 7 | 分发到目标方法（skeleton） | **L1**（+ L3 的路由信息） | `Server.dispatch`：拆 `"Svc.Method"` → `services.get` → `findMethod`（反射缓存） | 按 method id 查注册表 | 字符串路由，便于观察 |
| 8 | 执行业务逻辑 | **应用层**（框架外） | `m.invoke(svc, args, reply)`，**不持 labrpc 锁** | 业务线程池 | 可被 `cancel(true)` 打断 |
| 9 | 返回值编组 | **L2** | `LabGob.encode(replyObj)` + 字节统计 | `toByteArray()` | 同 #2 |
| 10 | 响应回传 + 解包回填 | **L4 回传 / L3 关联 / L2 解码 / L1 返回** | `deliver`（可能经 `timer` 延迟）→ `replyCh.offer` → `poll` 醒来 → `Copy.fieldsInto` | 读 socket → 按 requestId 找 future → 解码 → 返回 | 本项目"一个请求一个 `replyCh`"，天然一对一 |

**归纳**：

```
L1  → 步骤 1、7（客户端出入口 + 服务端方法定位）
L2  → 步骤 2、6、9、10 的解码部分
L3  → 步骤 3、4 的分帧、10 的关联
L4  → 步骤 4 的写出、5 的接收、10 的回传 + 全部故障注入
应用层 → 步骤 8
```

---

## 三、每层在本项目里的代码地图

### L1 代理/Stub

| 位置 | 职责 |
| --- | --- |
| `ClientEnd.call(svcMeth, args, reply)` | 客户端入口：转发给 `Network.call`，返回 boolean |
| `Server.dispatch(svcMeth, args)` | 服务端 skeleton：拆名、找服务、找方法、`new Reply()`、调用 |
| `Server.findMethod` + `methodCache` | 反射查找 + 缓存（`synchronized` 保护） |

**不该做**：不了解 `AppendEntries` 是什么；不做重试（重试在 `Clerk` / `Raft` 里）。

### L2 编解码

| 位置 | 职责 |
| --- | --- |
| `LabGob.encode / decode` | 对象 ↔ `byte[]`；对"未 `Serializable` / 未 `register`"告警 |
| `Copy.fieldsInto` | 把解码出来的 reply **逐字段写回调用方的 out 参数**（Java 没有指针，只能回填） |
| `Persister` 的 `clone()` | 严格说不是编解码，但同属"字节层面的防御性拷贝" |

**边界**：编解码**不持任何业务锁**，也不做路由。

### L3 协议层

| 元素 | 本项目 | 说明 |
| --- | --- | --- |
| 消息结构 | `Req{endName, svcMeth, byte[] args, replyCh}` | 最小可用集：谁发、调什么、参数、回哪去 |
| 方法路由 | 字符串 `"Raft.AppendEntries"` | 拆成 service + method |
| 请求-响应关联 | **每请求一个 `replyCh`（容量 1）** | 用"对象身份"代替请求 ID |
| 头部信息 | ❌ 无 | 没有 traceId / deadline / 压缩 / 版本号 |
| 分帧 | ❌ 无 | 队列元素天然是完整消息 |
| 错误码 | ❌ 不属于协议层 | 由应用层放进 reply 字段 |

**一句话**：本项目的协议层被压缩成"一个 `Req` 类 + 一个字符串路由约定"。

### L4 传输层

| 元素 | 本项目 | 说明 |
| --- | --- | --- |
| 通道 | `endCh`（`ArrayBlockingQueue(65536)`） | 有界 → 背压 |
| 派发 | `dispatcher`（单线程） | 取 → 交池 |
| 执行 | `workers`（cached 池） | `processReq` + handler（**池里套池**） |
| 延迟/乱序 | `timer`（`ScheduledThreadPool(2)`） | 200~2200ms 延迟 |
| 丢包 | `processReq` 里 10%/10% | 请求与回复各 10% |
| 断连 | `enable(name,false)` / `deleteServer` | 失败回复最多延迟 7s |
| 统计 | `AtomicInteger count` / `AtomicLong bytes` | 供 `TestCount` / `TestRPCBytes` |

**为什么故障注入放在 L4**：这些是"网络的行为"，与协议、编解码、业务都无关。

---

## 四、每层出问题的典型现象（排障表）

| 层 | 故障 | 现象 |
| --- | --- | --- |
| **L1** | `enable` 忘了调用 / server 被删 | 所有 `call` 恒为 `false`，服务端日志一条没有 |
| **L1** | Reply 类字段不是 `public` | `call` 返回 `true`，但 reply 全是默认值 |
| **L2** | Args/Reply 没实现 `Serializable` | 调用时抛 `IllegalArgumentException`（labgob） |
| **L2** | 类没 `register` | 只有告警，能跑（但暴露"忘了登记"） |
| **L3** | 方法名写错（`"Raft.AppendEntry"`） | `RpcException: 没有找到方法` → 被转成 RPC 失败 |
| **L3** | 用同一个 `replyCh` 等两个请求 | 结果串号 / 假超时 |
| **L4** | 队列满（容量太小） | 调用方卡在 `endCh.put`，Raft 心跳变慢 |
| **L4** | `workers` 用 `fixed(n)` | 嵌套提交 → **线程饥饿死锁**（所有 worker 在等 handler） |
| **L4** | `cleanup()` 后仍提交 | `RejectedExecutionException`（已兜住 → 返回 false） |
| 应用层 | handler 抛异常 | 客户端只看到 `false`；stderr 有 `[labrpc] handler ... 抛异常` |

---

## 五、一次 `AppendEntries` 穿过四层

```
① L1  ClientEnd.call("Raft.AppendEntries", args, reply)
② L2  LabGob.encode(args) → byte[]
③ L3  new Req{endName, svcMeth, args, replyCh}
④ L3/L4 endCh.put(req)                        ← 有界队列（背压点）
⑤ L4  dispatcher.poll → workers.execute(processReq)
⑥ L2  LabGob.decode(args)                     ← 一份全新对象（不共享引用）
⑦ L1  Server.dispatch: "Raft" + "AppendEntries" → 反射 → new AppendEntriesReply()
⑧ 应用  m.invoke(raftS1, args, reply)          ← 拿 S1 的 Raft 锁，改状态
⑨ L2  LabGob.encode(reply) → byte[]
⑩ L4→L3→L2→L1  deliver（可能被 timer 延迟）→ replyCh.offer → poll 醒来 → Copy.fieldsInto
```

**线程视角**：

| 步骤 | 执行线程 | 阻塞点 |
| --- | --- | --- |
| ①②③④ | 调用方（`task-N` / ticker / Clerk 线程） | ④ `endCh.put`（队列满时） |
| ⑤ | `labrpc-dispatch` | `endCh.poll(50ms)` |
| ⑥⑦⑨⑩ | `labrpc-worker`（`processReq`） | `FutureTask.get(100ms)` 轮询 |
| ⑧ | **另一条** `labrpc-worker` | handler 内部（可能拿锁） |
| ⑩（乱序版） | `labrpc-timer` | 到点执行 |

→ 一次 RPC 至少跨 **3 条线程**，若触发乱序则 4 条。这也是为什么"每个阻塞点都必须可取消"。

---

## 六、真实系统与本项目的差异清单

| 步骤 | 真实 RPC 框架 | 本项目模拟 | 为什么这样模拟 |
| --- | --- | --- | --- |
| 1 | 动态代理 / 代码生成 stub | 手写 `call("Svc.Method", ...)` | 让学生看清"按名字路由"这件事 |
| 2 | protobuf/Thrift 编解码 | Java 序列化 | 零依赖；顺带暴露"字段必须 public / 可序列化" |
| 3 | 请求头（traceId、超时、重试、压缩） | 无协议头 | 简化；用对象身份代替请求 ID |
| 4 | TCP 连接池 + 写缓冲 | `BlockingQueue` + `put` | 有界队列提供**背压**（socket 写缓冲也是） |
| 5 | 粘包/拆包、帧长度、半包处理 | 队列元素即消息 | 这部分不是本课重点 |
| 6 | 反序列化 + 大小限制 | `LabGob.decode` | 顺带统计字节 |
| 7 | 服务注册表 / 接口 ID / 路由表 | 字符串拆 `"Svc.Method"` + 反射 | 直白，便于调试 |
| 8 | 业务线程池隔离、熔断、限流 | `workers` 池（cached） | 需要能"被打断"（`cancel(true)`） |
| 9 | 压缩、流式返回 | 一次性 `byte[]` | 简化 |
| 10 | 读 socket → 按 ID 匹配 future → 唤醒 | `replyCh`（每请求私有）+ `poll` | 天然"一对一"，不需要 ID 映射表 |

**三条"没有被模拟"的真实复杂度**（可作扩展思考题）：

1. **连接与帧**：半包、心跳、连接重建；
2. **请求 ID 与多路复用**：一条连接上并发多个请求，需要 `ID → future` 映射表；
3. **超时与重试策略**：deadline 传播、幂等重试、退避、熔断。

---

## 七、四层的"责任边界"（谁不该做什么）

| 层 | 应该做 | **不应该**做 |
| --- | --- | --- |
| L1 Stub | 参数封装、调用转发、返回结果 | 业务逻辑、重试策略（本项目放在 `Clerk`） |
| L2 编解码 | 序列化、字段校验、版本兼容 | 持有锁、做 I/O |
| L3 协议 | 消息结构、方法路由、请求响应配对 | 搬运字节、解释业务语义 |
| L4 传输 | 排队、派发、延迟/丢包、统计 | 理解"命令语义"（它不知道 `AppendEntries` 是什么） |
| 应用层 | 状态机、幂等、提交日志 | 直接改 RPC 层状态；在 handler 里再发 RPC（会加深嵌套） |

> 这条边界在本项目里守得很严：`Network` 完全不知道 Raft 的存在，
> 它只认"服务名 + 方法名 + 两个对象"。

---

## 八、扩展练习

1. 给 `Req` 加 `requestId`，把 `replyCh` 换成 `Map<Integer, CompletableFuture<Object>>`。
   思考：这样能支持"一条连接多路复用"吗？`endCh` 还需要吗？
2. 把 `endCh` 改成无界 / 容量 64，分别跑 `PartA`，观察现象并解释。
3. 把 `workers` 从 cached 换成 `fixed(8)`，跑 `PartA`，用 `jstack` 证明"线程饥饿死锁"。
4. 在 L2 加一个"字段为 null 就告警"的检查，跑一遍所有测试，看看有多少历史包袱。
5. 在 L3 加一个 `deadline` 字段，让服务端在超时后直接返回 `false` 而不执行 handler。
   思考：这会破坏幂等吗？

---

## 九、一句话总结

> 四层各管一件事：
> **L1 负责"调谁"**、**L2 负责"怎么变成字节"**、**L3 负责"怎么把请求和响应配对、怎么路由"**、
> **L4 负责"怎么把字节送过去，以及怎么故意送不到"**；
> 应用层（handler）在框架之外，只关心业务。
>
> 本项目把 L3 压缩到极限（一个 `Req` + 一个字符串路由 + 每请求一个 `replyCh`），
> 把 L4 从 socket 换成"有界队列 + 线程池 + 定时器"，
> 从而在"没有网络"的环境里，完整保留了 RPC 的**语义**：幂等、乱序、超时、背压、取消。