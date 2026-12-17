# raft-course-java（学生版）

把 [raft-course](https://github.com/storage-courses/raft-course)（MIT 6.5840 风格）从 Go 迁移到 Java 的
**分阶段实验框架**：可运行的骨架 + 逐阶段指导 + 完整的测试用例。

> 本仓库**只包含学生骨架**（`lab/src`）与测试，**不提供参考实现**。
> 所以：在对应阶段完成之前，测试**一定会失败**——失败信息本身就是任务清单。

全部代码**零第三方依赖**，只用 JDK 17+（本机验证于 JDK 21）。

---

## 1. 快速开始

```bash
# 1) 编译（common/src + lab/src + tests/src -> out/lab）
./build.sh lab

# 2) 跑起来（此阶段应当是失败的：expected one leader, got none）
./run-tests.sh lab raft PartA

# 3) 按 docs/S1-选举.md 的 TODO 列表实现，再回来跑同一条命令
```

其它常用命令：

```bash
./run-tests.sh lab raft all        -n 3 -p 4    # 全部 Raft 用例，各跑 3 次，4 并发
./run-tests.sh lab kvraft all      -t 120      # 单用例超时 120s
./run-tests.sh lab shardkv testJoinLeave
VERBOSE=1 ./run-tests.sh lab raft PartA        # 打开 INFO 级日志
VERBOSE=0 ./run-tests.sh lab raft PartA | ./tools/dslogs --just VOTE,LEAD
```

> 也可以省略目标：`./run-tests.sh raft PartA` 会自动按 `lab` 处理。

---

## 2. 目录结构

```
raft-course-java/
├── common/src/course/           课程基础设施（学生不用改）
│   ├── labrpc/                  Network / ClientEnd / Server：模拟丢包、延迟、乱序、分区
│   ├── labgob/                  LabGob：编解码 + "类没 Serializable/没 register" 告警
│   ├── labstore/Persister.java  模拟磁盘（raftstate + snapshot 原子保存）
│   ├── util/                    Log（分级日志）、Tasks（go 的替身）
│   ├── test/                    T（断言）、Runner（测试运行器）
│   └── tools/                   Dslogs（日志过滤的实现）
├── tests/src/course/            测试用例（对着你的 lab/src 跑）
│   ├── raft/                    RaftTestConfig + RaftTests（PartA~D）
│   ├── kvraft/                  KvTestConfig + KvraftTests（3A/3B）
│   ├── shardctrler/             CtrlerTestConfig + ShardCtrlerTests（4A）
│   └── shardkv/                 ShardKvTestConfig + ShardKvTests（4B）
├── lab/src/course/              ★ 你要填的骨架（TODO(S1)…TODO(S7)）
├── docs/                        分阶段指导（见下）
├── tools/dslogs                 日志过滤的包装脚本（管道里用）
├── build.sh / run-tests.sh      编译 / 跑测试
└── out/lab/                     编译产物（./build.sh lab 生成，可随时删掉重编）
```

**为什么只给骨架、不给参考实现**：
骨架的价值是"能编译、能跑、并且给出**预期失败**"——失败信息精确告诉你还差什么
（例如 `expected one leader, got none` = 还没实现选举）。
每完成一个阶段，同一批用例就会有一批由红转绿，这就是进度条。

---

## 3. 实验阶段

> **建议先读 [90-RPC与测试框架.md](90-RPC与测试框架.md)**：它讲清 labrpc 的丢包/延迟/乱序模拟、
> 测试驱动的 `start1/crash1/connect`、以及**全项目最集中的并发案例（含 7 个动手实验）**。
> 读懂这一篇，后面的 Raft/kvraft/shardkv 都只是"往这个舞台上放角色"。

| 阶段 | 内容 | 主要文件 | 验收命令 |
| --- | --- | --- | --- |
| [S0](S0-环境与骨架.md) | 环境、编译、理解 labrpc/persister/测试框架 | — | `./build.sh lab` 通过 |
| [S1](S1-选举.md) | PartA：角色状态机、RequestVote、选举 ticker | `raft/Raft.java` §2§3 | `run-tests.sh lab raft PartA` |
| [S2](S2-日志复制.md) | PartB：RaftLog、Start、AppendEntries、apply | `raft/RaftLog.java`、`Raft.java` §4§7 | `... raft PartB` |
| [S3](S3-持久化.md) | PartC：persist/readPersist | `raft/Raft.java` §5 | `... raft PartC` |
| [S4](S4-快照.md) | PartD：doSnapshot/installSnapshot/InstallSnapshot | `raft/RaftLog.java`、`Raft.java` §6 | `... raft PartD` |
| [S5](S5-kvraft.md) | Lab3：单组线性一致 KV、幂等、快照 | `kvraft/*` | `... kvraft all` |
| [S6](S6-shardctrler.md) | Lab4A：配置序列与均衡算法 | `shardctrler/*` | `... shardctrler all` |
| [S7](S7-shardkv.md) | Lab4B：multi-raft 分片 KV、迁移、GC | `shardkv/*` | `... shardkv all` |

辅助文档：

- [90-RPC与测试框架.md](90-RPC与测试框架.md)：labrpc 实现 + 故障注入语义 + 测试驱动三件套 + 8 个并发案例 + 7 个实验任务（含验收点）+ 自测题。
- [91-测试与调试.md](91-测试与调试.md)：Runner 用法、日志 topic、怎么读失败信息、怎么加用例。
- [92-Java并发特性总览.md](92-Java并发特性总览.md)：项目用到的全部并发原语 + `InterruptedException` 的原理与处理规范。
- [93-interrupt机制.md](93-interrupt机制.md)：为什么需要 `interrupt`、可中断 API、常见用途与反模式、与 Go `context` 对照。
- [94-按模块的并发特性.md](94-按模块的并发特性.md)：按 Raft 选举/复制/应用/持久化/快照、kvraft、shardctrler、shardkv 逐模块拆解线程与原语。
- [95-数据与对象演化.md](95-数据与对象演化.md)：四个 Lab 的数据/结构/对象/功能如何逐层递进（含关系图与不变量累积表）。
- [96-RPC四层与十步对应.md](96-RPC四层与十步对应.md)：Stub/编解码/协议/传输 四层 × RPC 十个处理步骤与本项目代码的逐条对应（含排障表与扩展练习）。
- [97-幂等设计与问题汇总.md](97-幂等设计与问题汇总.md)：重复的 6 个来源 / 9 条路径、逐操作的幂等性判定、入口 vs apply 两处检查、去重表的 6 个陷阱、幂等≠线性一致≠exactly-once、评审 checklist。

---

## 4. 验收基线（教师实测，本机 JDK 21）

| 套件 | 用例数 | 耗时 | 结果 |
| --- | --- | --- | --- |
| raft PartA | 3 | 13.3s | 全部通过 |
| raft PartB | 10 | 33.3s | 全部通过 |
| raft PartC | 8 | 82.1s | 全部通过 |
| raft PartD | 7 | 46.6s | 全部通过 |
| kvraft（3A/3B，对齐 Go 版 23 个 + 3 个快速） | 26 | 约 8 分钟 | 全部通过 |
| shardctrler（4A） | 3 | 1.9s | 全部通过 |
| shardkv（4B） | 5 | 18.2s | 全部通过 |
| **合计** | **62** | **约 12 分钟** | **全绿** |

> 这张表是**完成全部阶段后应当达到的水平**（教师版实测），不是你现在就能跑出来的结果。
> 已对齐 Go 版：**Raft 28 个用例**（PartA 3 / PartB 10 / PartC 8 / PartD 7）、
> **kvraft 23 个用例**（3A 14 / 3B 9）+ 3 个本项目快速用例。
> 其中 2 个 `...Linearizable` 用例因未移植 porcupine，退化为"随机 key 的压力测试"（判定器写法见 [S5-kvraft.md](S5-kvraft.md) 的说明）。

实测命令：

```bash
# 你自己的实现：先编译成 out/lab，再逐个 Part 跑
./build.sh lab
for a in "raft PartA" "raft PartB" "raft PartC" "raft PartD" \
         "kvraft all" "shardctrler all" "shardkv all"; do
    ./run-tests.sh lab $a -t 200
done
```

`./run-tests.sh lab raft PartA` 则应按预期失败（`expected one leader, got none`），
表示骨架可用、测试链正常。

---

## 5. 与 Go 版的行为差异（有意为之）

| 项 | Go 版 | Java 版 | 原因 |
| --- | --- | --- | --- |
| 复制周期 `replicateInterval` | 30ms / 70ms 两个分支 | 40ms | 折中；JVM 线程调度比 goroutine 重 |
| Follower 推进 commitIndex | `commitIndex = LeaderCommit` | `min(LeaderCommit, PrevLogIndex+len(Entries))` | 修正 Go 版的越界隐患（原因见 [S2-日志复制.md](S2-日志复制.md) §2） |
| 快照测试迭代次数 | 30 | 10 | 缩短 JVM 上的总时长，仍能覆盖同样是 3 条路径 |
| 线性一致性检查 | porcupine | 按 key 的确定性模型 + 分区/崩溃断言 | 不引第三方依赖；见 S5 文档说明 |
| RPC 参数传递 | gob 编解码 | Java 序列化（LabGob） | 等价语义：过网线后不共享引用 |
| 新条目复制时机 | 死等 `replicateInterval` 到点 | `start()` 里 `notifyAll()` 立刻唤醒复制 ticker（心跳周期不变） | 把"新条目→发出 RPC"的延迟从"最多一个周期"降到"一次 RTT"；kvraft `Speed` 用例需要它 |
| `InstallSnapshot` | 无条件丢弃本地日志 | 按论文 §7 **保留同 term 的尾部** | 修复"不可靠网络 + 快照"下已提交条目被丢弃、进而丢数据的问题（由 3B 的 unreliable 用例暴露） |
| 快照尺寸断言 | 500 字节 | 800 字节 | Java 序列化每个流都带类描述符（约 +150~200B） |

---

## 6. 前置知识

- Java 基础（泛型、集合、`synchronized`、线程）
- 分布式系统基础（复制状态机、quorum、线性一致性）
- 建议先读 [90-RPC与测试框架.md](90-RPC与测试框架.md)（舞台）与 [S0-环境与骨架.md](S0-环境与骨架.md)（起点）。