# S6 Lab4A：shardctrler（配置中心）

> 目标：维护"shard → 组"的**不可变配置序列**，实现 Join/Leave/Move/Query，
> 并保证 Join 之后各组的 shard 数差 ≤ 1。
> 预计 2~3 小时。

---

## 1. 数据模型

```java
public class Config {
    public int num;                                     // 配置编号
    public int[] shards = new int[10];                  // shard -> gid
    public Map<Integer, List<String>> groups;           // gid -> servers
}
```

- `configs[0]` 是初始配置：没有组，10 个 shard 全归 gid 0（无效组）。
- 每次变更 **append 一份新的**，旧的永不修改（这样 `query(3)` 才有意义）。
- `query(num)`：`num < 0 || num >= size` → 返回最新；否则返回**副本**。

---

## 2. 要填的 TODO

### `CtrlerStateMachine.java`

| 方法 | 算法 |
| --- | --- |
| `query(num)` | 边界处理 + 返回 `configs.get(...).copy()` |
| `join(groups)` | 合并 groups → 建 `gid → [shard]` → 循环搬移直到差 ≤ 1 → 写回 `shards` → append |
| `leave(gids)` | 删组，收集"无主 shard"，逐个塞给当前最少的组 → append |
| `move(shard, gid)` | 复制一份改一个位置 → append |
| `gidWithMaxShards` | 若 gid 0 还有 shard 就返回 0；否则返回 shard 最多的 gid（**先排序**） |
| `gidWithMinShards` | 跳过 gid 0，返回 shard 最少的 gid（**先排序**） |

### `ShardCtrler.java` / `Clerk.java`

和 S5 的三段式完全同构，只是命令是 `Op`（4 种 type），并且**没有快照**。

```java
private OpReply command(Op op) {
    if (op.type != OpType.QUERY) {          // Query 无副作用，不去重
        synchronized (mu) {
            if (requestDuplicatedLocked(op.clientId, op.seqId)) return 上次结果;
        }
    }
    StartResult res = rf.start(op);
    if (!res.isLeader) return ErrWrongLeader;
    return 等 notifyChans[res.index];
}
```

---

## 3. Join 的均衡算法（手算一遍就懂了）

初始 `shards = [0×10]`，加入组 1：

```
gidToShards = {0: [0..9], 1: []}
循环：max=0（有 shard 就优先搬 0）→ min=1 → 搬 1 个
      {0: [1..9], 1: [0]}
      ... 直到 0 空、1 有 10 个 → max=1,min=1,差 0 → 结束
结果：[1×10]
```

再加入组 2：

```
{1: 10 个, 2: 0}
搬 5 次 → {1: 5, 2: 5}，差 0 → 结束
```

再加组 3（差会变成 4/3/3）：

```
{1: 5, 2: 5, 3: 0}
max=1(或2), min=3 → 搬；直到 max-min <= 1
```

**判定结束条件**是 `maxGid != 0 && len(max) - len(min) <= 1`
（`maxGid == 0` 表示还有未分配的 shard，必须继续搬）。

---

## 4. 确定性：这是 S6 唯一的"隐藏考点"

`gidToShards` 是 `HashMap`，遍历顺序不稳定。如果这样写：

```java
for (int gid : gidToShards.keySet()) {     // ✗ 顺序随机
    if (len > max) { maxGid = gid; }
}
```

两个副本可能选出不同的 `maxGid` → 算出不同的配置 → `configs` 序列分叉 →
`testMulti` 偶发失败（而且很难复现）。

正确做法：

```java
List<Integer> gids = new ArrayList<>(gidToShards.keySet());
gids.sort(Integer::compareTo);             // ★ 排序
```

同理，搬哪个 shard 也要确定：用 `gidToShards.get(maxGid).remove(0)`
（列表里的 shard 是按 0..9 顺序 append 的，所以取第一个是确定的）。

---

## 5. 验收

```bash
./run-tests.sh lab shardctrler all
./run-tests.sh lab shardctrler all -n 3
```

| 用例 | 检验点 |
| --- | --- |
| `testBasic` | 初始配置、join 1/2/3 组的均衡性、leave 后无残留、move 生效、历史配置不可变、`query(99)` 返回最新 |
| `testMulti` | 3 个客户端并发 join（不可靠网络），最终所有客户端看到同一份配置 |
| `testSnapshotNotNeeded` | 全组崩溃重启后配置序列仍然连续 |

---

## 6. 自查

- [ ] `configs[0]` 是默认配置，`num == 0`
- [ ] 每次变更 `num == configs.size()`
- [ ] `Config.copy()` 对 `groups` 做了深拷贝
- [ ] `gidWithMaxShards` / `gidWithMinShards` 都排序了
- [ ] Join 后任意两个非 0 组的 shard 数差 ≤ 1
- [ ] Query 不参与去重（它没有 clientId/seqId）

下一步 → [S7 shardkv](S7-shardkv.md)