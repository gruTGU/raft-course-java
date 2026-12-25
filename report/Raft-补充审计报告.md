# Raft 分片键值存储系统补充代码审计报告（第三轮）

> **审计对象**：`raft-course-java-student/lab/src/course/{raft,kvraft,shardctrler,shardkv}`  
> **审计定位**：聚焦影响分布式活性（Liveness）、崩溃恢复安全性与状态机不变量的真实协议/边界缺陷，不做吹毛求疵的风格化改动。  
> **基线状态**：在第二轮审查后，课程原版 62 个官方测试用例与 7 个历史补测均已全绿；本轮针对**整组重启恢复、组内分区旧主干扰下的分片迁移与清理、以及配置中心输入边界**进行了定向核查、3/3 稳定复现、最小闭环修复与全量回归。

---

## 1. 审计结论总览

| 编号 | 级别 | 涉及模块与文件 | 缺陷摘要 | 修复前复现 | 修复后复核 |
| --- | :---: | --- | --- | :---: | :---: |
| **A3-1** | **高（活性僵死）** | `Raft.java`、`ShardKvCommon.java`、`ShardKV.java` | 整组重启时快照仍停留在 `MOVE_OUT`，后续已提交的 `SHARD_GC` 留在旧任期 `tailLog` 中，因 Raft Figure 8 规则无法提交且无新日志触发，整个副本组永久卡死 | **3/3 稳定复现**（4s 超时） | **3/3 全部通过**（2.35–3.03s） |
| **A3-2** | **高（迁移活锁）** | `ShardKV.java`（`fetchShardsFromGroup`） | 源组 `servers[0]` 仅组内 Raft 分区而跨组 RPC 仍通时，旧主自认 `isLeader` 停在旧配置并返回 `ERR_NOT_READY`，拉取方直接 `break` 放弃探测同组健康多数派，导致迁移永久停滞 | **3/3 稳定复现**（4s 超时） | **3/3 全部通过**（2.04–2.28s） |
| **A3-3** | **高（清理活锁）** | `ShardKV.java`（`deleteShardsFromGroup`） | 源组旧主停在 `Config N` 但组内 Raft 分区，收到 `DeleteShardsData` 后内部 `SHARD_GC` 提交超时（1s）返回 `ERR_NOT_READY`，调用方直接 `break` 永不尝试真正 Leader，导致新 owner 永久滞留 `GC` 状态无法拉取 `Config N+1` | **3/3 稳定复现**（5s 超时） | **3/3 全部通过**（3.12–4.37s） |
| **A3-4** | **中（输入边界）** | `CtrlerStateMachine.java`（`move`、`join`） | `move(shard, gid)` 未校验 `gid > 0 && groups.containsKey(gid)`，允许将分片指派给不存在的组或 `gid=0`；`join` 亦未过滤 `gid <= 0` 及空服务器列表，破坏全局配置不变量并可能令 `ShardKV` 陷入不可恢复的 `MOVE_OUT` | **3/3 稳定复现** | **3/3 全部通过**（0.39–0.60s） |

---

## 2. 逐项根因分析与修复方案

### A3-1：整组重启后 `MOVE_OUT` 快照导致尾日志 `SHARD_GC` 无法重放（Figure 8 活性死锁）

1. **故障链还原**：
   - Group 1 在应用 Config 2 后将迁出分片置为 `MOVE_OUT`，并在日志下标 `K` 处触发快照（快照持久化 `status = MOVE_OUT`）。
   - Group 2 拉走分片后调用 Group 1 的 `DeleteShardsData`；Group 1 将 `SHARD_GC` 写入日志 `K+1`（任期 `T1`）提交并应用，但此时 `raftStateSize`（实测 `808 B`）低于阈值 `maxraftstate`（`2500 B`），未再次打快照。Group 2 收到 `OK` 后转为 `NORMAL`，此后不再重发清理。
   - 若此时 Group 1 整组崩溃并重启：所有副本从快照 `K` 恢复出 `MOVE_OUT`，`commitIndex = lastApplied = K`，`tailLog` 中保留着旧任期 `T1` 的 `SHARD_GC@K+1`。
   - 重启后 Group 1 选出任期 `T2 > T1` 的新主。依据 Raft Figure 8 约束，新主不能直接提交旧任期 `T1` 的日志，必须先提交一条 `T2` 条目。然而：
     - `fetchConfigTask` 被 `!allShardsNormalLocked()` 拦截（分片仍停留在 `MOVE_OUT`），无法拉取 Config 3；
     - 客户端读写该分片在进入 `rf.start()` 前即被 `matchGroupLocked` 拒绝并返回 `ErrWrongGroup`；
     - Group 2 已完成 GC，永远不会再次调用 `DeleteShardsData`。
   - 由此形成**闭环死锁**：既无本任期日志进入 Raft，也无法通过应用 `SHARD_GC@K+1` 解除 `MOVE_OUT` 闸门。
2. **修复措施**：
   - 在 `Raft.java` 新增只读查询 `public boolean hasCurrentTermEntry()`（判定 `!dead && role == Role.LEADER && log.last()[1] == currentTerm`），**不**在 `Raft` 内核自动追加空日志，避免破坏 `RaftTests.testBasicAgreePartB` 对首条业务命令下标为 `1` 的课程测试契约。
   - 在 `ShardKvCommon.java` 枚举 `RaftCommandType` 新增 `NO_OP`，并在 `ShardKV.applyRaftCommandLocked` 中幂等返回 `OK`。
   - 在 `ShardKV.java` 新增 `ensureCurrentTermEntry()`（按 `lastNoOpTerm` 保护，每个任期至多非阻塞提交一条 `NO_OP`，严格遵守 `mu -> Raft monitor` 锁序），在 `fetchConfigTask`、`shardMigrationTask`、`shardGCTask` 的 Leader 节拍入口调用。

### A3-2 & A3-3：组内分区旧主返回 `ERR_NOT_READY` 触发的迁移/清理活锁

1. **故障链还原**：
   - 在 Raft 未启用 `checkQuorum` 主动退位机制时，节点 `g1-0` 若仅被切断组内 Raft 链路（`srv1-0-*` 与 `srv1-*-0`）而跨组 RPC 端点仍连通，则 `g1-0` 在无更高任期 RPC 抵达期间会持续认为 `rf.getState().isLeader == true`，同时 `{g1-1, g1-2}` 已选出新任期真正 Leader 并推进到新配置。
   - **迁移阶段**：`fetchShardsFromGroup` 始终从 `servers.get(0)`（即 `g1-0`）探测；`g1-0` 停留在 Config 1 却自认 Leader，直接返回 `ERR_NOT_READY`。原代码遇到 `ERR_NOT_READY` 立即 `break`，导致永远不尝试 `g1-1/g1-2`。
   - **清理阶段**：`g1-0` 在 Config 2 被隔离后收到 `DeleteShardsData`，调用 `configCommand(SHARD_GC)` 无法凑齐多数派，等待 `1000 ms` 超时后因 `rf.getState().isLeader` 仍为真而返回 `ERR_NOT_READY`。`deleteShardsFromGroup` 同样遇 `ERR_NOT_READY` 立即 `break`，陷入每轮空耗 1 秒且永不切换副本的清理活锁，进而卡死新 owner 进入 `Config 3`。
2. **修复措施**：
   - 在 `ShardKV.java` 引入 `ConcurrentHashMap<Integer, Integer> groupLeaderIds` 缓存目标副本组最近一次成功的 Leader 下标。
   - `fetchShardsFromGroup` 与 `deleteShardsFromGroup` 均改为从 `groupLeaderIds.getOrDefault(gid, 0)` 起循环探测组内全部副本，**移除 `ERR_NOT_READY` 分支的提前 `break`**；命中 `OK` 时缓存当前下标，整轮均未成功时顺延起点 `(start + 1) % n`，彻底消除旧主遮蔽与固定首节点重试抖动。

### A3-4：`ShardCtrler` 接受非法目标组的 `Move` 与无效 `Join`

1. **缺陷根因**：
   - `CtrlerStateMachine.move(int shard, int gid)` 仅校验了 `0 <= shard < N_SHARDS`，未检查 `gid > 0 && next.groups.containsKey(gid)`，导致 `move(0, 999)`、`move(1, 0)`、`move(2, -1)` 均被写入正式配置，破坏 `c.groups.containsKey(gid) || gid == 0` 约束，且若被下发到 `ShardKV` 将使旧 owner 进入无人拉取的永久 `MOVE_OUT`。
   - `CtrlerStateMachine.join(servers)` 仅过滤 `gid == 0`，未拦截负 `gid` 或空服务器清单。
2. **修复措施**：
   - `move` 收紧为 `if (shard >= 0 && shard < Config.N_SHARDS && gid > 0 && next.groups.containsKey(gid))`，对非法目标组保持原映射不变并安全递增配置号。
   - `join` 增加 `if (gid == null || gid <= 0 || list == null || list.isEmpty()) continue;` 过滤非法组注册。

---

## 3. 复测与全量回归实测记录

1. **定向复现套件（`Round3AuditRepro`，4 场景 × 3 轮 = 12 轮）**：
   - **修复前**：`0/12` 通过（场景 1 整组重启 `snapMoveOut=true, raftSize=808` 下 `3/3` 超时；场景 2 迁移 `3/3` 超时；场景 3 清理 `3/3` 超时；场景 4 配置边界 `3/3` 检出 `shard[0]=999, shard[1]=0, shard[2]=-1, groups=[1, -2, 9]`）。
   - **修复后**：`12/12` 全部通过（场景 1：`2.53s / 2.35s / 3.03s`；场景 2：`2.26s / 2.04s / 2.28s`；场景 3：`3.12s / 4.37s / 3.99s`；场景 4：`0.39s / 0.60s / 0.45s`）。
2. **历史第二轮复现套件（`AuditRepro`，7 场景）**：`7/7` 全部通过（无回归）。
3. **课程官方全量测试套件（62 用例）**：
   - `raft all`（`-p 2 -t 200 -v`）：**28/28 PASS**
   - `kvraft all`（`-p 4 -t 200 -v`）：**26/26 PASS**
   - `shardctrler all`（`-t 200 -v`）：**3/3 PASS**
   - `shardkv all`（`-t 200 -v`）：**5/5 PASS**
   - 编译与警告：`./build.sh lab` 46 个源文件 0 错误，`lab/` 无任何 `[labgob]` 未注册告警。
