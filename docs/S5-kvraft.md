# S5 Lab3：kvraft（单组线性一致 KV）

> 目标：在 Raft 之上实现 `Get/Put/Append`，语义等价于"单机 map + 原子性"，
> 且在丢包、分区、崩溃、重启、快照后都保持线性一致。
> 预计 3~5 小时（Raft 写对之后这一段会很快）。

---

## 1. 要填的 TODO

文件：`lab/src/course/kvraft/{KVServer,Clerk}.java`

| 位置 | 要做的事 |
| --- | --- |
| 构造函数 | 启动 applyTask；从 `persister.readSnapshot()` 恢复 |
| `Get` | **读也要走 Raft**：`rf.start(Op{...,type=GET})` → 非 leader 回 `ErrWrongLeader` → 等 `notifyChans[index]` |
| `PutAppend` | 先查 `duplicateTable`（重复直接返回上次结果）→ `rf.start(...)` → 等结果 |
| `applyTask` | ① 丢弃 `index <= lastApplied` ② 写操作二次幂等检查 ③ 应用状态机 ④ 仅 leader 时 `offer` 结果 ⑤ 超限做快照 |
| `makeSnapshot` | 编码 `{kv, duplicateTable}` → `rf.snapshot(index, bytes)` |
| `restoreFromSnapshot` | 解码并替换这两个字段 |
| `Clerk.get/putAppend` | 记住 `leaderId`；失败轮转；**成功后才 `seqId++`** |

---

## 2. 三段式模板（S5/S6 完全一样，S7 也照抄）

```java
public void PutAppend(PutAppendArgs args, PutAppendReply reply) {
    // ① 快速路径：重复请求直接返回
    synchronized (mu) {
        if (requestDuplicatedLocked(args.clientId, args.seqId)) {
            reply.err = duplicateTable.get(args.clientId).reply.err;
            return;
        }
    }
    // ② 提交
    StartResult res = rf.start(new Op(args.key, args.value, type, args.clientId, args.seqId));
    if (!res.isLeader) { reply.err = ERR_WRONG_LEADER; return; }
    // ③ 等待
    BlockingQueue<OpReply> ch = getNotifyChannel(res.index);
    OpReply r = ch.poll(CLIENT_REQUEST_TIMEOUT_MS, TimeUnit.MILLISECONDS);   // 超时 = ErrTimeout
    removeNotifyChannel(res.index);
    reply.err = r == null ? ERR_TIMEOUT : r.err;
}
```

### 三个"必须这样"的理由

1. **`notifyChans` 按 index 分**：用全局 channel 会让并发客户端收到别人的结果。
2. **`LinkedBlockingQueue<>(1)`**：applyTask 用 `offer` 投递，等待方超时走了也不会阻塞 apply。
3. **等待在锁外**：持 `mu` 等 500ms 会把所有 RPC handler 挡住。

---

## 3. 幂等：为什么入口和 apply 要各查一次

| 检查点 | 挡住什么 |
| --- | --- |
| 入口（RPC handler） | 客户端超时重发：上一次其实已经提交成功，不必再占日志 |
| apply 时 | 同一条命令在日志里出现两次：leader 切换前后各写了一次 |

判据是 `seqId <= 已记录的 seqId`（不是 `==`）：客户端串行发请求，
更早的 seqId 一定是重复投递。

**`Clerk` 的配合**：只有成功才 `seqId++`，所以重试携带相同 seqId。

---

## 4. 快照必须包含去重表

```java
SnapshotState st = new SnapshotState();
st.kv = new HashMap<>(stateMachine.kv);
st.duplicateTable = new HashMap<>(duplicateTable);     // ★ 漏了这个就会重复 Append
rf.snapshot(index, LabGob.encode(st));
```

漏掉会怎样：重启后去重表为空，客户端重发一个已经在快照里的 `Append`，
服务端认为它是新请求 → 又追加一次 → 值多了一段 → 测试报 `append` 结果不符。

---

## 5. 关于"线性一致性检查"的说明

Go 版用 porcupine 检查完整历史。本 Java 版用**可判定的模型**代替（`KvraftTests`）：

- 每个并发客户端用**自己的 key**，所以最终值必然是"按序拼接"，可以精确断言；
- 分区场景断言"少数派不能提交成功、恢复后能继续"；
- 崩溃场景断言"重启后能读到之前的值"。

这不能覆盖 porcupine 能发现的全部问题（例如跨 key 的乱序），
但对本 Lab 的实现错误（串号、丢幂等、快照漏字段、读写不走日志）已经足够敏感。
如果要做完整检查，可以在 `tests/` 里加一个按 key 回溯搜索的判定器（本仓库未提供）。

---

## 6. 验收

```bash
./run-tests.sh lab kvraft all
./run-tests.sh lab kvraft all -n 3
```

| 用例 | 检验点 |
| --- | --- |
| `basic3A` | Put/Get/Append/覆盖写/读不存在的 key |
| `concurrent3A` | 5 客户端并发，各自 key 的最终值正确（检查串号与幂等） |
| `unreliable3A` | 丢包下仍收敛 |
| `persist3A` | 全组崩溃重启后数据还在 |
| `partition3A` | 少数派不提交；恢复后能继续（检查 `ErrTimeout` + 重试语义） |
| `snapshot3B` | raft state ≤ 8×maxraftstate；崩溃后从快照恢复 |
| `snapshotRecoverManyClients3B` | 多客户端 + 快照 + 重启组合 |

---

## 7. 自查

- [ ] Get 也进 Raft（否则分区时读会读到旧值）
- [ ] `applyTask` 里 `msg.commandIndex <= lastApplied` 的丢弃
- [ ] 只有 leader 才投递结果
- [ ] 快照包含 `duplicateTable`
- [ ] `seqId` 只在成功后自增
- [ ] 没用全局 channel 收结果

下一步 → [S6 shardctrler](S6-shardctrler.md)