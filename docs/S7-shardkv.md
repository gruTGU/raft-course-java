# S7 Lab4B：shardkv（multi-raft 分片 KV）

> 目标：多个 Raft 组各管一部分 shard；配置变更时能迁移数据、迁移完成后清理旧数据；
> 整个过程中客户端始终看到一致的结果。
> 预计 6~10 小时（本项目最难的一段）。

---

## 1. 核心设计：4 种命令复用同一条 Raft 日志

```java
enum RaftCommandType { CLIENT_OPERATION, CONFIG_CHANGE, SHARD_MIGRATION, SHARD_GC }

class RaftCommand { RaftCommandType type; Object data; }
```

**客户端读写**和**运维操作**都 `rf.start(...)`，因此它们之间有一个全局线性顺序。
这正是"配置变更不能破坏一致性"的根本保证：

- `CONFIG_CHANGE` 在 index `i` 提交 → 所有 `< i` 的客户端操作都已应用，所有 `> i` 的都看到新配置；
- 迁移数据本身也是日志条目 → 不会出现"迁移了一半的分片被读到"。

代价：三个后台任务必须"以 leader 身份 + 通过 Raft"执行，不能直接改本地状态。

---

## 2. 分片状态机

```
                 applyNewConfig（本组新得到该 shard，源组 != 0）
        Normal ─────────────────────────────────────► MOVE_IN（不服务）
           ▲                                              │ GetShardsData 成功
           │ applyShardGC（GC → NORMAL）                  ▼
           │                                            GC（可服务）
           │ applyNewConfig（本组失去该 shard）             │ 通知旧组删除成功
           └──────────── MOVE_OUT（不服务）◄──────────────┘
                    applyShardGC（MOVE_OUT → 清空数据）
```

`matchGroup` 的判定：

```java
return currentConfig.shards[shard] == gid
        && (status == NORMAL || status == GC);
```

`GC` 也允许服务，是因为"数据已完整搬到我这"，只剩旧组在清理。

---

## 3. 要填的 TODO（`lab/src/course/shardkv/ShardKV.java`）

### §A 客户端路径

```java
public void PutAppend(PutAppendArgs args, PutAppendReply reply) {
    synchronized (mu) {
        if (!matchGroupLocked(args.key)) { reply.err = ERR_WRONG_GROUP; return; }
        if (requestDuplicatedLocked(args.clientId, args.seqId)) { reply.err = ...; return; }
    }
    StartResult res = rf.start(new RaftCommand(CLIENT_OPERATION, op));
    if (!res.isLeader) { reply.err = ERR_WRONG_LEADER; return; }
    OpReply r = await(res.index);
    reply.err = r.err;
}
```

### §B apply 循环

```java
RaftCommand cmd = (RaftCommand) msg.command;
OpReply r = switch (cmd.type) {
    case CLIENT_OPERATION -> applyClientOperationLocked((Op) cmd.data);
    case CONFIG_CHANGE    -> applyNewConfigLocked((Config) cmd.data);
    case SHARD_MIGRATION  -> applyShardMigrationLocked((ShardOperationReply) cmd.data);
    case SHARD_GC         -> applyShardGCLocked((ShardOperationArgs) cmd.data);
};
if (rf.getState().isLeader) notifyChans[index].offer(r);
if (maxraftstate != -1 && rf.getRaftStateSize() >= maxraftstate) makeSnapshotLocked(index);
```

三个 apply 的要点：

```java
// 配置变更：序号必须连续
if (currentConfig.num + 1 != newConfig.num) return ERR_WRONG_CONFIG;
for (每个 shard) {
    if (我的旧配置没有、新配置有我)  sm.status = (旧归属 != 0) ? MOVE_IN : 保持NORMAL;
    if (我的旧配置有我、新配置没有)  sm.status = (新归属 != 0) ? MOVE_OUT : 保持;
}
prevConfig = currentConfig; currentConfig = newConfig;

// 迁移：版本必须精确匹配，且只接收 MOVE_IN 的分片
if (data.configNum == currentConfig.num) {
    for (每个 shard) { if (status == MOVE_IN) { kv.putAll(data); status = GC; } }
    合并 duplicateTable（取 seqId 更大的）
}

// GC：两个角色共用同一个函数
if (args.configNum == currentConfig.num) {
    for (每个 shard) {
        if (status == GC)        status = NORMAL;                 // 我是新 owner，收尾
        else if (status == MOVE_OUT) shards.put(i, 新的空状态机);  // 我是旧 owner，真删
    }
}
```

### §C 三个后台协议

```java
// 拉配置（100ms）：闸门 = 所有 shard 都回到 NORMAL，否则跳过
if (rf.getState().isLeader && 所有 shard.status == NORMAL) {
    Config c = mck.query(currentConfig.num + 1);
    if (c.num == currentConfig.num + 1) configCommand(new RaftCommand(CONFIG_CHANGE, c));
}

// 拉分片（50ms）：对 MOVE_IN 的分片，按 prevConfig 找源组
GetShardsData{configNum=currentConfig.num, shardIds} → 成功则 configCommand(SHARD_MIGRATION, reply)

// 清分片（50ms）：对 GC 的分片，按 prevConfig 找旧组
DeleteShardsData{configNum, shardIds} → 成功则 configCommand(SHARD_GC, args)
```

组间 RPC handler：

```java
public void GetShardsData(args, reply) {
    if (!leader) { reply.err = ERR_WRONG_LEADER; return; }
    if (currentConfig.num < args.configNum) { reply.err = ERR_NOT_READY; return; }
    拷贝 shardData + duplicateTable（必须拷贝，不能给内部 map 的引用！）
    reply.configNum = args.configNum; reply.err = OK;
}

public void DeleteShardsData(args, reply) {
    if (!leader) { reply.err = ERR_WRONG_LEADER; return; }
    if (currentConfig.num > args.configNum) { reply.err = OK; return; }  // 幂等
    configCommand(new RaftCommand(SHARD_GC, args)); reply.err = OK;
}
```

---

## 4. 四条必须守住的不变量（评审用）

| # | 不变量 | 由什么保证 |
| --- | --- | --- |
| I1 | 同一 shard 任一时刻最多一个组在服务 | 配置变更走 Raft；本组置 MOVE_OUT、新组置 MOVE_IN，两者都不服务 |
| I2 | 配置序号连续，不跳版 | 只 `query(n+1)` + `applyNewConfig` 校验 `n+1` |
| I3 | 上一次迁移未结束不拉下一版 | `fetchConfigTask` 的 "all NORMAL" 闸门 |
| I4 | GC 一定发生在迁移之后 | GC 只对 `GC` 状态发起，而 `GC` 只能由迁移成功设置 |
| I5 | 跨组重试不重复生效 | 去重表随分片迁移 |
| I6 | 重启后路由与数据一致 | 快照包含 `shards + dupTable + currentConfig + prevConfig` |

---

## 5. 五个真实踩过的坑

| 坑 | 现象 | 修法 |
| --- | --- | --- |
| 快照漏了 `currentConfig` | 重启后所有请求 `ErrWrongGroup` | 快照里加配置 |
| 空快照不预建 10 个分片 | 重启后 `shards.get(i)` 为 null → NPE | `restoreFromSnapshot` 里 `computeIfAbsent` |
| 迁移时把内部 map 直接放进 reply | 源组后续修改会污染已发出的数据（同进程测试里会炸） | 用 `copyData()` |
| `matchGroup` 只允许 NORMAL | 迁移完成到 GC 完成之间的 ~50ms 持续 `ErrWrongGroup`，测试超时 | 允许 `GC` |
| 不判断"有 shard 不是 NORMAL"就拉新配置 | 两版配置交错，`prevConfig` 与状态对不上，迁移指向错误源组 | 加闸门 |

---

## 6. 验收

```bash
./run-tests.sh lab shardkv all
./run-tests.sh lab shardkv all -n 2
```

| 用例 | 检验点 |
| --- | --- |
| `testStaticShards` | 不迁移时的基本读写（等价于 kvraft + 路由） |
| `testJoinLeave` | join 1→3 组、leave 组 3，全过程中 10 个分片的值都正确 |
| `testSnapshot` | 快照 + 每组崩一个副本后数据仍在、状态不膨胀 |
| `testMissChange` | 某副本错过配置变更后能靠日志重放追平 |
| `testUnreliable` | 丢包下迁移/GC 仍幂等收敛 |

---

## 7. 自查

- [ ] 4 种命令都通过 `rf.start` 提交，没有人偷偷改本地状态
- [ ] `fetchConfigTask` 有 "all NORMAL" 闸门
- [ ] 迁移只接收 `MOVE_IN` 的分片，成功后置 `GC`
- [ ] GC 只对 `GC` 状态发起，且成功后自己推进到 `NORMAL`
- [ ] 去重表随分片迁移
- [ ] 快照包含 4 样东西，空快照预建 10 个分片
- [ ] 组间 RPC 返回的是**拷贝**

---

## 8. 做完之后可以挑战

1. 修 `applyShardGCLocked` 里"一个异常状态就中断整批"的问题（改成 `continue`）。
2. 迁移成功后立刻 `break`，不要对源组 3 个副本各发一次（省日志）。
3. 给迁移/GC 加指数退避。
4. 打开更严格的编译告警（`javac -Xlint:all`）把你代码里的告警清干净。