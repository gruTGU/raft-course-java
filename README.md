# Raft 课程实验实现说明

本目录是 `raft-course-java-student` 的完整实现。`docs/S0`–`S7` 要求学生补完的
`TODO(S1)`–`TODO(S7)` 已全部实现；`common/`、`tests/`、`docs/` 以及
`build.sh`、`run-tests.sh` 的内容均未改动（仅为匹配文档里的 `./build.sh` 用法，
给三个脚本补了可执行位）。

实现只用 JDK 17+ 标准库，全部为进程内模拟 RPC，无第三方依赖。

---

## 1. 验收结果

本次在 macOS 上使用 OpenJDK 25（`javac --release 17`）重新编译全部 46 个源文件并运行全部课程用例与重复稳定性压测。

| 套件 | 用例数 | 结果 | 命令 |
| --- | ---: | --- | --- |
| Raft / PartA–PartD | 28 | **全部通过**（另加 PartA `-n 5` 15/15、PartD `-n 2` 14/14） | `./run-tests.sh lab raft all -p 2 -t 200 -v` |
| kvraft / 3A–3B | 26 | **全部通过** | `./run-tests.sh lab kvraft all -p 4 -t 200 -v` |
| shardctrler / 4A | 3 | **全部通过**（另加 `-n 3` 9/9） | `./run-tests.sh lab shardctrler all -t 200 -v` |
| shardkv / 4B | 5 | **全部通过**（另加 `-n 2` 10/10） | `./run-tests.sh lab shardkv all -t 200 -v` |
| **合计** | **62** | **全部通过（含追加稳定性测试共 110/110）** | |

此前的 OpenJDK 25 串行测试记录显示，Raft 全套的 JVM 线程峰值为 116–127，
单跑 PartC 时为 78–86。这些线程数来自调整慢回包处理之前的版本。

常用命令：

```bash
./build.sh lab                          # common/src + lab/src + tests/src -> out/lab
./run-tests.sh lab raft all -t 240
./run-tests.sh lab kvraft all -t 200
./run-tests.sh lab shardctrler all -t 200
./run-tests.sh lab shardkv all -t 200
```

`out/` 是构建产物（已在 `.gitignore` 中），可随时删掉后用 `./build.sh lab` 重建。

---

## 2. 改了哪些文件

只修改了 `lab/src/course/` 下四个实验包；没有改测试或基础设施。

| 阶段 | 修改文件 |
| --- | --- |
| S1–S4 Raft | `raft/Raft.java`（完整实现）、`raft/RaftLog.java`（日志/快照/冲突合并）；`raft/AppendEntriesReply.java` 已还原回原协议定义 |
| S5 kvraft | `kvraft/KVServer.java`、`kvraft/Clerk.java`、`kvraft/KvCommon.java` |
| S6 shardctrler | `shardctrler/ShardCtrler.java`、`shardctrler/CtrlerStateMachine.java`、`shardctrler/Clerk.java`、`shardctrler/CtrlerCommon.java` |
| S7 shardkv | `shardkv/ShardKV.java`、`shardkv/Clerk.java`、`shardkv/ShardKvCommon.java`、`shardkv/MemoryKVStateMachine.java` |

---

## 3. 分阶段实现内容

### S1 — 领导者选举（`Raft.java`）

- 角色状态机：`FOLLOWER / CANDIDATE / LEADER`；降级只在 term 变大时清 `votedFor` 并持久化，
  同 term 收到 leader 消息只降级；按论文 §5.2 不在 `becomeFollowerLocked` 里重置选举计时器，
  仅在收到合法 leader 消息、发起选举或投出赞成票时重置，防止日志落后的高 term 节点压制选举。
- `RequestVote`：term 对齐、每 term 一票、日志新旧比较（先比最后一条 term，再比 index）、
  投票后持久化并重置选举计时器；同一候选人的重试保持幂等。
- 随机选举超时 250–400ms（`ThreadLocalRandom` + `System.nanoTime()`）；`becomeCandidate` 重置计时器；
  当选或降级时取消未返回的拉票任务。
- 所有 RPC 都在锁外发送；回包后重新检查 `(currentTerm, role, term)`（`contextLostLocked`），
  防止迟到选票或旧 leader 回包影响新任期。
- `kill()` 置 dead、`notifyAll`、interrupt 所有 ticker，并关闭 RPC 线程池。
- 设置 `VERBOSE=0` 或 `VERBOSE=1` 即可查看 `TERM`、`VOTE`、`LEAD`、`LOG1`、`LOG2`、`CMIT`、`APLY`、`PERS`、`SNAP` 日志。

### S2 — 日志复制与 apply（`Raft.java`、`RaftLog.java`）

- `RaftLog` 采用「哨兵条目」索引：`size() = snapLastIdx + tailLog.size()`，`idx/at` 越界主动抛异常。
- `AppendEntries`：三条拒绝路径（本地太短 / 已被快照裁掉 / prev term 冲突）均带冲突信息；
  当 `prevLogIndex < log.snapLastIdx` 但 `entries` 覆盖到快照之后时，校验哨兵 term 后直接切片合并尾部，
  无需扩展 `AppendEntriesReply`；按 Figure 2 只从「同 index 不同 term」的第一个冲突点截断并追加（`mergeFrom`），
  **不会因为旧 AE 晚到而删掉已匹配的尾部**。`appendFrom` 仍保留原始的「强制截断并追加」语义。
- `nextIndex` 冲突加速回退：太短时跳到 follower 末尾；term 冲突时利用 `firstFor` / `conflictIndex`；
  迟到的失败回包用 `args.prevLogIndex == nextIndex[peer]-1` 过滤，回退下限为 `matchIndex[peer]+1`。
- 提交规则：只提交当前 term 的多数派条目（防止 Figure 8），`getMajorityIndexLocked` 对
  `matchIndex` 副本排序取中位数；`matchIndex` 只做 max 更新；`installSnapshotToPeer` 按 S4 §2.2 不推进 `commitIndex`。
- apply 循环：等待条件用 `wait()/notifyAll()`；锁内复制索引范围、**锁外**投递 `ApplyMsg`，
  投递后推进 `lastApplied`；`commitIndex` 夹取到本地日志末尾；支持可中断的 `offer(50ms)` 投递。
- 写入响应：`start()` 追加后或有效回包仍有滞后日志时提前唤醒复制 ticker，按 per-peer 的
  `lastSentNanos` 只向确有滞后日志的副本发送，已同步的健康副本保持 40ms 心跳节拍，避免无谓心跳广播。

### S3 — 持久化（`Raft.java`、`RaftLog.java`）

- `PersistState` 保存 `currentTerm / votedFor / snapLastIdx / snapLastTerm / tailLog`，
  不含 snapshot 字节。
- `persistLocked()` 用 `persister.save(raftstate, snapshot)` 原子保存两份；
  在 start、成功 append、投票、candidate、follower term 变化、snapshot、InstallSnapshot 处持久化。
- 构造时先 `readPersist` 再启动 ticker；恢复后把 `commitIndex` / `lastApplied` 对齐到
  `snapLastIdx`，避免重放快照里已有的命令。

### S4 — 快照（`Raft.java`、`RaftLog.java`）

- 应用层 `snapshot(index, bytes)` 校验 `index <= commitIndex`、`index > snapLastIdx` 后裁剪日志，
  保留 `index` 之后的尾巴；重复/过期调用幂等。
- `InstallSnapshot`：对齐 term（`>=`，同 term candidate 也降级）、幂等忽略旧快照；安装前等待
  apply 正在投递的批次结束（`applyInProgress` 闸门），避免旧命令/旧快照乱序交错；然后持久化并
  通过 `snapPending` 唤醒 apply 线程投递 `ApplyMsg.ofSnapshot(...)`。
- 按 `docs/README.md` 的差异说明，`RaftLog.installSnapshot` 按论文 §7 **保留同 term 的尾部**：
  若本地 `index` 处 term 与 leader 快照一致，则保留其后日志；否则才清空日志。
- apply 循环在投递快照后把 `lastApplied` 和 `commitIndex` 抬到快照位置。

### S5 — kvraft（`KVServer.java`、`Clerk.java`、`KvCommon.java`）

- `Get` 也走 Raft，保证线性一致读；`Put` / `Append` 入口与 apply 两处做 `seqId <= last` 去重。
- `notifyChans` 按 index 分桶；`rf.start(op)` 与 waiter 登记在同一把 `mu` 内完成，消除
  「apply 早于 waiter 登记」窗口；通知带实际 `Op`，waiter 用 `sameOp` 比对，换主后同 index
  的另一条命令不会串号。
- 等待在锁外 `poll(500ms)`，apply 侧用 `offer` 非阻塞投递；超时让 Clerk 带同一 `seqId` 重试。
- 快照包含 `kv` 与 `duplicateTable`；构造时先恢复快照再启动 Raft；快照覆盖的 waiter 立刻收到
  超时结果并换 leader 重试。
- `Clerk` 缓存 leaderId、失败轮转、**成功才 `seqId++`**。

### S6 — shardctrler（`ShardCtrler.java`、`CtrlerStateMachine.java`、`Clerk.java`、`CtrlerCommon.java`）

- 不可变配置序列 `configs`，`query` 返回深拷贝；`Join/Leave/Move/Query` 全部走 Raft。
- `Join` 的均衡算法所有排序/选择都是确定性的（gid 升序、shard 升序；gid 0 有分片优先搬空），
  拒绝 `gid <= 0` 或空服务器列表，最终任意两个非 0 组的 shard 数差 ≤ 1；`Leave` 把无主 shard 逐个给当前最少组；`Move` 同时校验分片边界与目标 `gid > 0 && groups.containsKey(gid)`，拒绝把分片指派到不存在的副本组。
- 客户端请求入口/apply 两处去重（Query 不去重）；每次 RPC 带唯一 `requestId`，
  apply 只向匹配的 waiter 投递，避免换主后同 index 串号。
- 按文档不做快照，重启后靠 Raft 重放日志重建配置状态机。

### S7 — shardkv（`ShardKV.java`、`Clerk.java`、`MemoryKVStateMachine.java`、`ShardKvCommon.java`）

- 四种业务命令加一种新主空操作共五种 `RaftCommandType`（`CLIENT_OPERATION / CONFIG_CHANGE / SHARD_MIGRATION / SHARD_GC / NO_OP`）
  共用同一条 Raft 日志，客户端读写和运维操作有全局线性顺序。
- 分片状态机：`NORMAL / MOVE_IN / MOVE_OUT / GC`；`matchGroup` 允许 `NORMAL` 与 `GC` 服务；
  GC 只可能对已迁移完成的 `GC` 状态发起。
- 后台任务：
  - 新主本任期日志保障（`ensureCurrentTermEntry`）：后台主循环发现 `rf.hasCurrentTermEntry()` 为假时按任期至多提交一条 `NO_OP`，防止整组重启后快照停在 `MOVE_OUT` 而 `tailLog` 中旧任期 `SHARD_GC` 因 Figure 8 规则无法提交导致永久僵死；
  - 拉配置（100ms）：只有所有 shard 回到 `NORMAL` 才拉 `currentConfig.num+1`，`applyNewConfig` 校验连续；
  - 拉分片（50ms）：对 `MOVE_IN` 按 `prevConfig` 找源组，使用 `groupLeaderIds` 轮转探测全组（不在 `ErrNotReady` 时提前 `break`，绕过被分区隔离的旧主），拷贝 data + duplicateTable，成功后置 `GC`；
  - GC（50ms）：对 `GC` 找旧组轮转探测全组调 `DeleteShardsData`（内部也走 Raft），确认后本地 GC→`NORMAL`。
- 组间 RPC 返回深拷贝，绝不把内部 map 引用交给调用方；迁移只接收 `MOVE_IN` 的分片，并合并去重表
  （同 clientId 取 seqId 更大的项）。
- 快照包含 `shards + duplicateTable + currentConfig + prevConfig + lastApplied`；恢复时预建 10 个
  shard、补齐 null；重启后路由与数据一致。
- 每次 RPC 提交使用全局唯一 `requestId`；等待者按 requestId 匹配，旧 waiter 不会拿到同 index
  新命令的 OK/GET 值，超时则重试。
- `Clerk` 收到 `ErrWrongGroup` 后重新查配置。若归属未变，从组内下一个副本开始重试，
  避免因单个副本配置落后而一直等待。写操作只在成功后自增 `seqId`。
- `kill()` 会中断后台配置查询。查询每次重试前检查退出条件，控制器离线时也能停止。

---

## 4. 关键设计/修过的正确性点

1. **复制重试与慢回包**
   复制循环通常只向每个副本发送一个在途请求。等待满 120 毫秒后，下一轮就可以重发，
   以便从节点及时收到心跳。每个副本额外保留一条较早的请求，最长等待约 2.5 秒，
   覆盖模拟网络最长约 2.2 秒的回包延迟。后续重发只替换较新的请求。
   `AppendEntries` 和 `InstallSnapshot` 共用这个限制。节点降级时取消本任期在途复制，
   `kill()` 时关闭 RPC 线程池。
2. **同 term 旧 AE 的安全性**
   原骨架提示的 `appendFrom` 是无条件截到 prev 再追加，但网络乱序时同 term、较短的旧 AE
   可能晚到；若其 entries 与本地一致，不应该截掉后面的已提交尾部。`AppendEntries` 改用
   `RaftLog.mergeFrom`：只有发现 term 冲突才从冲突点截断，否则保留已匹配的更长尾部；
   `appendFrom` 保留原始强制语义。审查自测 `StaleAppendTruncationTest` 修复后为 NOT REPRODUCED。
3. **快照边界和安装**
   follower 遇到 `prevLogIndex < snapLastIdx` 时，若 `entries` 覆盖到 `snapLastIdx` 及之后，
   校验哨兵 term 后直接切片合并尾部（无需在 `AppendEntriesReply` 扩展额外字段）；否则按快照边界拒绝。
   安装快照保留同 term 尾部；apply/InstallSnapshot 之间用 `applyInProgress` 闸门保证 applyCh
   顺序。快照和 raftstate 始终同一次 `save`。
4. **请求身份与线性一致**
   `KVServer`、`ShardCtrler`、`ShardKV` 均在同一把 `mu` 内原子完成 `rf.start` 与等待者登记
   （遵循 `Service.mu -> Raft monitor` 单向锁序），按 `(isLeader, startTerm, Op/requestId)` 精确匹配；
   失主、任期变更或被快照覆盖的等待者立即唤醒返回 `ErrWrongLeader`；写请求在入口与 apply 两处按
   `(clientId, seqId)` 去重；`Get`、`Query` 也通过 Raft。
5. **确定性**
   shardctrler 的均衡、`gidWithMax/MinShards`、搬运 shard 顺序均显式排序；状态机不依赖时间/随机数。

---

## 5. 说明与边界

- `RaftLog.appendFrom` 仍按骨架/文档的「截断 prev 之后再追加」原语义保留；Raft handler 用的是
  更安全的 `mergeFrom`。如果直接对 `RaftLog` 调用 `appendFrom(prev, List.of())`，仍会截断尾部。
- Raft 内核本身不额外追加 leader 的 no-op 条目（保留 `RaftTests.testBasicAgreePartB` 首条日志下标为 1 的约定）；而在 `ShardKV` 应用层提供 `NO_OP` 命令，由后台主循环在 `!rf.hasCurrentTermEntry()` 时按任期至多追加一次，彻底消除整组重启后 `MOVE_OUT` 快照 + 旧任期 `SHARD_GC` 尾日志无法重放的活锁。
- shardctrler 按文档不做快照（配置序列很小），靠 Raft 重放恢复。
- 配置把 shard 移交给 gid 0（全部组退出、分片无主）时，本组会将对应分片重置为空的 `NORMAL`
  状态机，避免全部 leave 后重新 join 时旧数据复活。
- 测试目录未增删用例；以上结果均为仓库原测试通过。

---

## 6. 复核命令（可选）

```bash
./build.sh lab
./run-tests.sh lab raft all -t 240
./run-tests.sh lab kvraft all -t 200
./run-tests.sh lab shardctrler all -t 200
./run-tests.sh lab shardkv all -t 200
```

如果之前有残留 `out/`，可以直接重跑 `./build.sh lab`；它会重建 `out/lab`。
