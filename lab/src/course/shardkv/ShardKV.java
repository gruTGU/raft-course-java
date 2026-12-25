package course.shardkv;

import course.labgob.LabGob;
import course.labrpc.ClientEnd;
import course.labstore.Persister;
import course.raft.ApplyMsg;
import course.raft.Raft;
import course.raft.StartResult;
import course.raft.State;
import course.shardctrler.Config;
import course.util.Tasks;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static course.shardkv.ShardKvCommon.*;

/**
 * 分片 KV 服务端（S7）。
 *
 * <h2>三块核心逻辑</h2>
 * <pre>
 *   §A 客户端路径：matchGroup 判断 -> rf.start -> 等 notifyChans
 *   §B apply 循环：4 种 RaftCommand 分派（客户端操作 / 配置变更 / 迁移 / GC）
 *   §C 三个后台协议：拉配置(100ms) / 拉分片(50ms) / 清分片(50ms)
 * </pre>
 *
 * <h2>四条必须守住的不变量</h2>
 * <ol>
 *   <li>同一个 shard 在任一时刻最多只有一个组在服务（靠"配置变更也走 Raft"）；</li>
 *   <li>配置序号必须连续（只拉 currentNum+1），且上一次迁移没结束前不拉下一版；</li>
 *   <li>GC 只能由新 owner 在拿到数据（状态变 GC）之后发起；</li>
 *   <li>去重表必须随分片一起迁移，否则跨组重试会重复执行 Append。</li>
 * </ol>
 */
public class ShardKV {

    static {
        // 在本类第一次被使用（早于任何 RPC/快照）时就登记所有会过网线的类型。
        ShardKvCommon.registerAll();
        course.labgob.LabGob.register(SnapshotState.class);
        course.labgob.LabGob.register(MemoryKVStateMachine.class);
    }

    public static final int N_SHARDS = Config.N_SHARDS;

    /** 组内副本数的兜底值（正常路径从 Config.groups 中取服务器清单）。 */
    private static final int DEFAULT_GROUP_SIZE = 3;
    /** 内部命令（配置/迁移/GC）等待 apply 的最长时间。 */
    private static final long INTERNAL_REQUEST_TIMEOUT_MS = 1000L;
    /** 多源组并行迁移/GC 单轮等待 worker 收敛的上限（有界等待，避免单个慢组卡死整轮）。 */
    private static final long WORKER_JOIN_TIMEOUT_MS = 5000L;

    public static class SnapshotState implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        public Map<Integer, MemoryKVStateMachine> shards;
        public Map<Long, LastOperationInfo> duplicateTable;
        public Config currentConfig;
        public Config prevConfig;
        /** 快照生成时已经 apply 到的日志下标（Raft 的 snapLastIdx 应与之一致）。 */
        public int lastApplied;
    }

    /**
     * 一个正在等待某个日志下标结果的请求。
     *
     * <p>每个请求携带 {@code (startTerm, requestId)} 与独立队列：rf.start 与登记在同一把
     * {@code mu} 内完成（锁顺序 {@code mu -> Raft monitor}），消除 apply 早于登记的竞态；
     * 换主或同 index 被新任期覆盖时，apply 侧立刻返回 {@code ErrWrongLeader} 唤醒旧等待者。
     */
    private static final class PendingRequest {
        final int startTerm;
        final long requestId;
        final BlockingQueue<OpReply> queue = new ArrayBlockingQueue<>(1);

        PendingRequest(int startTerm, long requestId) {
            this.startTerm = startTerm;
            this.requestId = requestId;
        }
    }

    // ==================================================================
    // §1 状态与构造
    // ==================================================================

    final int me;
    final int gid;
    final Raft rf;
    final int maxraftstate;
    final Function<String, ClientEnd> makeEnd;
    final BlockingQueue<ApplyMsg> applyCh = new LinkedBlockingQueue<>();
    final Object mu = new Object();

    int lastApplied = 0;
    Map<Integer, MemoryKVStateMachine> shards = new HashMap<>();
    Map<Integer, List<PendingRequest>> notifyChans = new HashMap<>();
    Map<Long, LastOperationInfo> duplicateTable = new HashMap<>();
    Config currentConfig = Config.defaultConfig();
    Config prevConfig = Config.defaultConfig();
    final course.shardctrler.Clerk mck;
    /** 缓存跨组 RPC 的目标组 leader 下标，用于轮转探测并绕过被分区隔离的旧主。 */
    private final ConcurrentHashMap<Integer, Integer> groupLeaderIds = new ConcurrentHashMap<>();
    /** 已为该任期提交过 NO_OP 的最大 term，避免同任期后台线程重复提交空日志。 */
    private int lastNoOpTerm = 0;

    /**
     * 每次 rf.start 用的全局唯一 requestId。用随机种子 + 全局递增：不只是本服务器内
     * 唯一，跨副本也不容易撞号（否则别的副本写入同一 index 的命令可能恰好对上旧 waiter）。
     */
    private static final AtomicLong NEXT_REQUEST_ID =
            new AtomicLong(new java.security.SecureRandom().nextLong());

    private volatile boolean dead = false;
    private Thread applyThread;
    private Thread fetchConfigThread;
    private Thread migrationThread;
    private Thread gcThread;

    public ShardKV(ClientEnd[] servers, int me, Persister persister, int maxraftstate,
                   int gid, ClientEnd[] ctrlers, Function<String, ClientEnd> makeEnd) {
        this.me = me;
        this.gid = gid;
        this.maxraftstate = maxraftstate;
        this.makeEnd = makeEnd;
        this.mck = new course.shardctrler.Clerk(ctrlers);

        // 10 个分片必须先建出来，否则 matchGroup 会 NPE
        for (int i = 0; i < N_SHARDS; i++) {
            shards.put(i, new MemoryKVStateMachine());
        }
        // 先读快照再 new Raft：Raft 一旦启动就可能收到新的 InstallSnapshot 覆盖 persister，
        // 在那之前把磁盘上配套的快照读进来，状态最干净。
        byte[] snapshot = persister.readSnapshot();
        if (snapshot != null && snapshot.length > 0) {
            restoreFromSnapshot(snapshot);
        }

        this.rf = new Raft(servers, me, persister, applyCh);

        applyThread = Tasks.spawnLoop("shardkv-" + gid + "-" + me + "-apply", this::applyTask);
        fetchConfigThread = Tasks.spawnLoop("shardkv-" + gid + "-" + me + "-config", this::fetchConfigTask);
        migrationThread = Tasks.spawnLoop("shardkv-" + gid + "-" + me + "-migrate", this::shardMigrationTask);
        gcThread = Tasks.spawnLoop("shardkv-" + gid + "-" + me + "-gc", this::shardGCTask);
    }

    public Raft getRaft() {
        return rf;
    }

    public int gid() {
        return gid;
    }

    public void kill() {
        dead = true;
        rf.kill();
        interrupt(applyThread);
        interrupt(fetchConfigThread);
        interrupt(migrationThread);
        interrupt(gcThread);
        synchronized (mu) {
            OpReply wrongLeader = errorReply(ERR_WRONG_LEADER);
            for (List<PendingRequest> list : notifyChans.values()) {
                for (PendingRequest p : list) {
                    p.queue.offer(wrongLeader);
                }
            }
            notifyChans.clear();
        }
    }

    private static void interrupt(Thread t) {
        if (t != null) {
            t.interrupt();
        }
    }

    public static int key2shard(String key) {
        int shard = 0;
        if (key != null && !key.isEmpty()) {
            shard = (int) key.charAt(0);
        }
        return shard % N_SHARDS;
    }

    // ==================================================================
    // §A 客户端 RPC
    // ==================================================================

    public void Get(GetArgs args, GetReply reply) {
        String key = args == null || args.key == null ? "" : args.key;
        // 先检查是否 leader：配置落后的 follower 不应返回 ErrWrongGroup 误导客户端反复刷新配置。
        if (!rf.getState().isLeader) {
            reply.err = ERR_WRONG_LEADER;
            return;
        }
        // Get 也进 Raft：保证线性一致读。它没有副作用，所以不进去重表。
        Op op = new Op();
        op.key = key;
        op.type = OpType.GET;
        op.clientId = 0;
        op.seqId = 0;

        RaftCommand cmd = newCommand(RaftCommandType.CLIENT_OPERATION, op);
        PendingRequest pending;
        int index;
        synchronized (mu) {
            if (!matchGroupLocked(key)) {
                reply.err = ERR_WRONG_GROUP;
                return;
            }
            StartResult res = rf.start(cmd);
            if (res == null || !res.isLeader) {
                reply.err = ERR_WRONG_LEADER;
                return;
            }
            index = res.index;
            pending = new PendingRequest(res.term, cmd.requestId);
            notifyChans.computeIfAbsent(index, k -> new ArrayList<>(1)).add(pending);
        }
        OpReply r = awaitPending(index, pending, CLIENT_REQUEST_TIMEOUT_MS);
        reply.err = r.err;
        reply.value = r.value == null ? "" : r.value;
    }

    public void PutAppend(PutAppendArgs args, PutAppendReply reply) {
        if (args == null || args.key == null) {
            reply.err = ERR_WRONG_GROUP;
            return;
        }
        if (!rf.getState().isLeader) {
            reply.err = ERR_WRONG_LEADER;
            return;
        }
        Op op = new Op();
        op.key = args.key;
        op.value = args.value;
        op.type = "Append".equals(args.op) ? OpType.APPEND : OpType.PUT;
        op.clientId = args.clientId;
        op.seqId = args.seqId;

        RaftCommand cmd = newCommand(RaftCommandType.CLIENT_OPERATION, op);
        PendingRequest pending;
        int index;
        synchronized (mu) {
            // ① 快速路径：分片不在本组，或这个请求已经应用过。
            if (!matchGroupLocked(args.key)) {
                reply.err = ERR_WRONG_GROUP;
                return;
            }
            if (requestDuplicatedLocked(args.clientId, args.seqId)) {
                LastOperationInfo info = duplicateTable.get(args.clientId);
                reply.err = info != null && info.reply != null ? info.reply.err : OK;
                return;
            }
            // ② 提交与登记在同一 mu 内完成（遵循 mu -> Raft monitor 单向锁序），消除 apply 早于登记窗口。
            StartResult res = rf.start(cmd);
            if (res == null || !res.isLeader) {
                reply.err = ERR_WRONG_LEADER;
                return;
            }
            index = res.index;
            pending = new PendingRequest(res.term, cmd.requestId);
            notifyChans.computeIfAbsent(index, k -> new ArrayList<>(1)).add(pending);
        }
        // ③ 锁外等待 apply（最多 CLIENT_REQUEST_TIMEOUT_MS）。
        OpReply r = awaitPending(index, pending, CLIENT_REQUEST_TIMEOUT_MS);
        reply.err = r.err;
    }

    /** key 的 shard 是否归本组且可服务（NORMAL 或 GC）。 */
    private boolean matchGroupLocked(String key) {
        if (key == null) {
            return false;
        }
        int shard = key2shard(key);
        MemoryKVStateMachine sm = shards.get(shard);
        if (sm == null) {
            return false;
        }
        return currentConfig.shards[shard] == gid
                && (sm.status == ShardStatus.NORMAL || sm.status == ShardStatus.GC);
    }

    private boolean requestDuplicatedLocked(long clientId, long seqId) {
        LastOperationInfo info = duplicateTable.get(clientId);
        return info != null && seqId <= info.seqId;
    }

    /** 在锁外等待已登记的 PendingRequest；退出前清理自身登记。 */
    private OpReply awaitPending(int index, PendingRequest pending, long timeoutMs) {
        OpReply r = null;
        try {
            r = pending.queue.poll(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            synchronized (mu) {
                removeWaiterLocked(index, pending);
            }
        }
        return r == null ? errorReply(ERR_TIMEOUT) : r;
    }

    private void removeWaiterLocked(int index, PendingRequest pending) {
        List<PendingRequest> list = notifyChans.get(index);
        if (list == null) {
            return;
        }
        list.remove(pending);
        if (list.isEmpty()) {
            notifyChans.remove(index);
        }
    }

    private static OpReply errorReply(String err) {
        OpReply r = new OpReply();
        r.err = err;
        return r;
    }

    // ==================================================================
    // §B apply 循环
    // ==================================================================

    private void applyTask() {
        while (!rf.killed() && !dead) {
            ApplyMsg msg;
            try {
                msg = applyCh.take();
            } catch (InterruptedException e) {
                return;
            }
            if (msg == null) {
                continue;
            }

            // ---- 快照消息 ----
            if (msg.snapshotValid) {
                synchronized (mu) {
                    if (msg.snapshotIndex <= lastApplied) {
                        continue;
                    }
                    restoreFromSnapshot(msg.snapshot);
                    lastApplied = msg.snapshotIndex;
                    // 被快照覆盖的等待者不可能再等到普通 command apply，立刻唤醒其换主重试。
                    OpReply wrongLeader = errorReply(ERR_WRONG_LEADER);
                    Iterator<Map.Entry<Integer, List<PendingRequest>>> it = notifyChans.entrySet().iterator();
                    while (it.hasNext()) {
                        Map.Entry<Integer, List<PendingRequest>> e = it.next();
                        if (e.getKey() <= msg.snapshotIndex) {
                            for (PendingRequest p : e.getValue()) {
                                p.queue.offer(wrongLeader);
                            }
                            it.remove();
                        }
                    }
                }
                continue;
            }
            if (!msg.commandValid) {
                continue;
            }

            // ---- 普通日志消息 ----
            int index = msg.commandIndex;
            synchronized (mu) {
                if (index <= lastApplied) {
                    continue;   // 重复投递（快照/重放）直接丢弃
                }
                OpReply r;
                try {
                    r = applyRaftCommandLocked(msg.command);
                } catch (RuntimeException e) {
                    System.err.println("[shardkv " + gid + "-" + me + "] apply @" + index + " failed: " + e);
                    r = new OpReply();
                    r.err = ERR_WRONG_CONFIG;
                }
                lastApplied = index;

                long requestId = msg.command instanceof RaftCommand rc ? rc.requestId : 0L;
                List<PendingRequest> waiters = notifyChans.remove(index);
                if (waiters != null) {
                    State st = rf.getState();
                    OpReply wrongLeader = errorReply(ERR_WRONG_LEADER);
                    for (PendingRequest w : waiters) {
                        if (r != null && st.isLeader && st.term == w.startTerm && w.requestId == requestId) {
                            w.queue.offer(copyReply(r));
                        } else {
                            w.queue.offer(wrongLeader);
                        }
                    }
                }

                if (maxraftstate != -1 && rf.getRaftStateSize() >= maxraftstate) {
                    try {
                        makeSnapshotLocked(index);
                    } catch (RuntimeException e) {
                        System.err.println("[shardkv " + gid + "-" + me + "] snapshot @" + index + " failed: " + e);
                    }
                }
            }
        }
    }

    private OpReply applyRaftCommandLocked(Object command) {
        OpReply r = new OpReply();
        if (!(command instanceof RaftCommand cmd) || cmd.type == null) {
            r.err = ERR_WRONG_CONFIG;
            return r;
        }
        switch (cmd.type) {
            case CLIENT_OPERATION -> {
                return applyClientOperationLocked((Op) cmd.data);
            }
            case CONFIG_CHANGE -> {
                return applyNewConfigLocked((Config) cmd.data);
            }
            case SHARD_MIGRATION -> {
                return applyShardMigrationLocked((ShardOperationReply) cmd.data);
            }
            case SHARD_GC -> {
                return applyShardGCLocked((ShardOperationArgs) cmd.data);
            }
            case NO_OP -> {
                r.err = OK;
                return r;
            }
            default -> {
                r.err = ERR_WRONG_CONFIG;
                return r;
            }
        }
    }

    private OpReply applyClientOperationLocked(Op op) {
        OpReply r = new OpReply();
        if (op == null || op.type == null) {
            r.err = ERR_WRONG_GROUP;
            return r;
        }
        // apply 时再判一次：handler 判断与真正 apply 之间配置可能已经变了。
        if (!matchGroupLocked(op.key)) {
            r.err = ERR_WRONG_GROUP;
            return r;
        }
        int shard = key2shard(op.key);
        MemoryKVStateMachine sm = shards.get(shard);

        if (op.type == OpType.GET) {
            // 读没有副作用：不查/不写去重表，只要在 Raft 顺序里读到最新状态即可。
            String v = sm.get(op.key);
            if (v == null) {
                r.err = ERR_NO_KEY;
                r.value = "";
            } else {
                r.err = OK;
                r.value = v;
            }
            return r;
        }

        // 写操作：唯一正确性保证的幂等检查（同一条命令可能在日志里出现两次）。
        if (requestDuplicatedLocked(op.clientId, op.seqId)) {
            LastOperationInfo info = duplicateTable.get(op.clientId);
            return info != null && info.reply != null ? copyReply(info.reply) : errorReply(OK);
        }

        if (op.type == OpType.PUT) {
            sm.put(op.key, op.value == null ? "" : op.value);
        } else if (op.type == OpType.APPEND) {
            sm.append(op.key, op.value == null ? "" : op.value);
        } else {
            r.err = ERR_WRONG_GROUP;
            return r;
        }
        r.err = OK;

        LastOperationInfo info = new LastOperationInfo();
        info.seqId = op.seqId;
        info.reply = copyReply(r);
        duplicateTable.put(op.clientId, info);
        return r;
    }

    private OpReply applyNewConfigLocked(Config newConfig) {
        OpReply r = new OpReply();
        if (newConfig == null || newConfig.shards == null
                || newConfig.num != currentConfig.num + 1) {
            r.err = ERR_WRONG_CONFIG;
            return r;
        }
        Config next = newConfig.copy();
        Config old = currentConfig;

        for (int i = 0; i < N_SHARDS; i++) {
            int oldOwner = old.shards[i];
            int newOwner = next.shards[i];
            MemoryKVStateMachine sm = shards.computeIfAbsent(i, k -> new MemoryKVStateMachine());
            if (oldOwner != gid && newOwner == gid) {
                // 本组新得到这个 shard：源组非 0 要拉数据，源为 0 直接就是空分片。
                sm.status = oldOwner != 0 ? ShardStatus.MOVE_IN : ShardStatus.NORMAL;
            } else if (oldOwner == gid && newOwner != gid) {
                // 本组失去这个 shard：新 owner 非 0 要等它来拉；新 owner 为 0（全部组退出）时
                // 没人会来拉取，直接重置为空的 NORMAL 状态机，避免后续重新 join 时旧数据复活。
                if (newOwner != 0) {
                    sm.status = ShardStatus.MOVE_OUT;
                } else {
                    shards.put(i, new MemoryKVStateMachine());
                }
            }
        }
        prevConfig = old;
        currentConfig = next;
        r.err = OK;
        return r;
    }

    private OpReply applyShardMigrationLocked(ShardOperationReply data) {
        OpReply r = new OpReply();
        if (data == null || data.configNum != currentConfig.num) {
            r.err = ERR_WRONG_CONFIG;
            return r;
        }
        boolean appliedAny = false;
        if (data.shardData != null) {
            for (Map.Entry<Integer, Map<String, String>> e : data.shardData.entrySet()) {
                Integer sid = e.getKey();
                if (sid == null || sid < 0 || sid >= N_SHARDS) {
                    continue;
                }
                MemoryKVStateMachine sm = shards.computeIfAbsent(sid, k -> new MemoryKVStateMachine());
                if (sm.status != ShardStatus.MOVE_IN) {
                    continue;   // 重复的迁移命令 / 已经迁移完的分片，忽略
                }
                Map<String, String> incoming = e.getValue();
                if (incoming != null) {
                    sm.kv.putAll(incoming);
                }
                sm.status = ShardStatus.GC;
                appliedAny = true;
            }
        }
        // 去重表随分片迁移；仅在确实接收了 MOVE_IN 分片时合并，同一个 clientId 取 seqId 更大的那条。
        if (appliedAny && data.duplicateTable != null) {
            for (Map.Entry<Long, LastOperationInfo> e : data.duplicateTable.entrySet()) {
                if (e.getKey() == null || e.getValue() == null) {
                    continue;
                }
                LastOperationInfo incoming = e.getValue();
                LastOperationInfo mine = duplicateTable.get(e.getKey());
                if (mine == null || mine.seqId < incoming.seqId) {
                    duplicateTable.put(e.getKey(), incoming.copy());
                }
            }
        }
        r.err = OK;
        return r;
    }

    private OpReply applyShardGCLocked(ShardOperationArgs args) {
        OpReply r = new OpReply();
        if (args == null || args.configNum != currentConfig.num) {
            r.err = ERR_WRONG_CONFIG;
            return r;
        }
        if (args.shardIds != null) {
            for (Integer sid : args.shardIds) {
                if (sid == null || sid < 0 || sid >= N_SHARDS) {
                    continue;
                }
                MemoryKVStateMachine sm = shards.get(sid);
                if (sm == null) {
                    continue;
                }
                if (sm.status == ShardStatus.GC) {
                    // 我是新 owner：数据已就绪，清理通知已发出，可以恢复服务。
                    sm.status = ShardStatus.NORMAL;
                } else if (sm.status == ShardStatus.MOVE_OUT) {
                    // 我是旧 owner：数据已被拉走，真正删掉。
                    shards.put(sid, new MemoryKVStateMachine());
                }
                // 其他状态：重复/迟到的 GC 命令，忽略即可（幂等）。
            }
        }
        r.err = OK;
        return r;
    }

    /** 新建一条带本次提交唯一 requestId 的 Raft 命令（每次重试都要重新 new 一条）。 */
    private RaftCommand newCommand(RaftCommandType type, Object data) {
        RaftCommand cmd = new RaftCommand(type, data);
        cmd.requestId = NEXT_REQUEST_ID.getAndIncrement();
        return cmd;
    }

    /** 提交一条内部命令并等待 apply 回包；失败（超时/失去 leadership）时由调用方下一轮重试。 */
    private OpReply configCommand(RaftCommand cmd) {
        PendingRequest pending;
        int index;
        synchronized (mu) {
            StartResult res = rf.start(cmd);
            if (res == null || !res.isLeader) {
                return errorReply(ERR_WRONG_LEADER);
            }
            index = res.index;
            pending = new PendingRequest(res.term, cmd.requestId);
            notifyChans.computeIfAbsent(index, k -> new ArrayList<>(1)).add(pending);
        }
        return awaitPending(index, pending, INTERNAL_REQUEST_TIMEOUT_MS);
    }

    // ==================================================================
    // §C 三个后台协议
    // ==================================================================

    /**
     * Raft §8 / Figure 8 活锁防护：整组重启后，若快照仍停在 MOVE_OUT 等非 NORMAL 状态而后续
     * SHARD_GC 已提交在旧任期 tailLog 中，新主在追加本任期日志前无法推进 commitIndex。
     * 后台主循环发现本任期尚无日志时提交至多一条 NO_OP，安全触发旧任期日志重放与状态收敛。
     */
    private void ensureCurrentTermEntry() {
        State st = rf.getState();
        if (!st.isLeader || rf.hasCurrentTermEntry()) {
            return;
        }
        synchronized (mu) {
            if (dead || rf.killed()) {
                return;
            }
            State cur = rf.getState();
            if (!cur.isLeader || rf.hasCurrentTermEntry() || lastNoOpTerm == cur.term) {
                return;
            }
            StartResult res = rf.start(newCommand(RaftCommandType.NO_OP, null));
            if (res != null && res.isLeader) {
                lastNoOpTerm = res.term;
            }
        }
    }

    private void fetchConfigTask() {
        while (!rf.killed() && !dead) {
            if (!Tasks.sleepQuietly(FETCH_CONFIG_INTERVAL_MS)) {
                return;
            }
            if (rf.killed() || dead || Thread.currentThread().isInterrupted()) {
                return;
            }
            if (!rf.getState().isLeader) {
                continue;
            }
            ensureCurrentTermEntry();

            int nextNum;
            synchronized (mu) {
                // 闸门：还有 shard 不是 NORMAL（迁移/GC 未完成）就绝不拉下一版配置。
                if (!allShardsNormalLocked()) {
                    continue;
                }
                nextNum = currentConfig.num + 1;
            }

            Config next;
            try {
                next = mck.query(nextNum, () -> dead || rf.killed() || Thread.currentThread().isInterrupted());
            } catch (RuntimeException e) {
                continue;
            }
            if (rf.killed() || dead || Thread.currentThread().isInterrupted()) {
                return;
            }
            if (next == null || next.num != nextNum) {
                continue;   // 配置中心还没到下一版
            }
            configCommand(newCommand(RaftCommandType.CONFIG_CHANGE, next));
        }
    }

    private boolean allShardsNormalLocked() {
        for (int i = 0; i < N_SHARDS; i++) {
            MemoryKVStateMachine sm = shards.get(i);
            if (sm == null || sm.status != ShardStatus.NORMAL) {
                return false;
            }
        }
        return true;
    }

    private void shardMigrationTask() {
        while (!rf.killed() && !dead) {
            if (!Tasks.sleepQuietly(SHARD_MIGRATION_INTERVAL_MS)) {
                return;
            }
            if (rf.killed() || dead || Thread.currentThread().isInterrupted()) {
                return;
            }
            if (!rf.getState().isLeader) {
                continue;
            }
            ensureCurrentTermEntry();

            Map<Integer, List<Integer>> todo;
            int configNum;
            synchronized (mu) {
                todo = getShardByStatusLocked(ShardStatus.MOVE_IN);
                configNum = currentConfig.num;
            }
            if (todo.isEmpty()) {
                continue;
            }

            if (todo.size() == 1) {
                Map.Entry<Integer, List<Integer>> e = todo.entrySet().iterator().next();
                migrateOneGroup(e.getKey(), configNum, e.getValue());
                continue;
            }
            // 多源组并行拉取（有界 join），避免单个宕机/分区源组的长超时阻塞其他健康源组。
            List<Thread> workers = new ArrayList<>(todo.size());
            for (Map.Entry<Integer, List<Integer>> e : todo.entrySet()) {
                final int srcGid = e.getKey();
                final List<Integer> shardIds = e.getValue();
                Thread w = Tasks.spawnLoop("shardkv-" + gid + "-" + me + "-migrate-" + srcGid,
                        () -> migrateOneGroup(srcGid, configNum, shardIds));
                workers.add(w);
            }
            if (!joinWorkers(workers)) {
                return;
            }
        }
    }

    private void migrateOneGroup(int srcGid, int configNum, List<Integer> shardIds) {
        if (rf.killed() || dead || Thread.currentThread().isInterrupted() || !rf.getState().isLeader) {
            return;
        }
        ShardOperationReply data = fetchShardsFromGroup(srcGid, configNum, shardIds);
        if (data == null) {
            return;
        }
        configCommand(newCommand(RaftCommandType.SHARD_MIGRATION, data));
    }

    /** 从旧 owner（prevConfig 中的归属组）拉 MOVE_IN 分片；锁外轮转全组，避免卡在分区旧主。 */
    private ShardOperationReply fetchShardsFromGroup(int sourceGid, int configNum,
                                                     List<Integer> shardIds) {
        List<String> servers = groupServersFromPrevConfig(sourceGid);
        int n = servers.size();
        if (n == 0) {
            return null;
        }
        ShardOperationArgs args = new ShardOperationArgs();
        args.configNum = configNum;
        args.shardIds = new ArrayList<>(shardIds);

        int start = Math.floorMod(groupLeaderIds.getOrDefault(sourceGid, 0), n);
        for (int i = 0; i < n; i++) {
            if (rf.killed() || dead) {
                return null;
            }
            int idx = (start + i) % n;
            ClientEnd end = endFor(servers.get(idx));
            if (end == null) {
                continue;
            }
            ShardOperationReply reply = new ShardOperationReply();
            boolean ok;
            try {
                ok = end.call("ShardKV.GetShardsData", args, reply);
            } catch (RuntimeException e) {
                continue;
            }
            if (!ok) {
                continue;
            }
            if (OK.equals(reply.err) && reply.configNum == configNum) {
                groupLeaderIds.put(sourceGid, idx);
                return reply;
            }
            // 不因 ERR_NOT_READY 提前 break：被组内分区隔离的旧主仍自认 leader 且停在旧配置，
            // 必须继续探测同组其余副本才能命中已切到新配置的真正 leader。
        }
        groupLeaderIds.put(sourceGid, (start + 1) % n);
        return null;
    }

    private void shardGCTask() {
        while (!rf.killed() && !dead) {
            if (!Tasks.sleepQuietly(SHARD_GC_INTERVAL_MS)) {
                return;
            }
            if (rf.killed() || dead || Thread.currentThread().isInterrupted()) {
                return;
            }
            if (!rf.getState().isLeader) {
                continue;
            }
            ensureCurrentTermEntry();

            Map<Integer, List<Integer>> todo;
            int configNum;
            synchronized (mu) {
                todo = getShardByStatusLocked(ShardStatus.GC);
                configNum = currentConfig.num;
            }
            if (todo.isEmpty()) {
                continue;
            }

            if (todo.size() == 1) {
                Map.Entry<Integer, List<Integer>> e = todo.entrySet().iterator().next();
                gcOneGroup(e.getKey(), configNum, e.getValue());
                continue;
            }
            // 多源组并行清理（有界 join），避免单个慢源组阻塞其他源组的 GC 推进。
            List<Thread> workers = new ArrayList<>(todo.size());
            for (Map.Entry<Integer, List<Integer>> e : todo.entrySet()) {
                final int oldGid = e.getKey();
                final List<Integer> shardIds = e.getValue();
                Thread w = Tasks.spawnLoop("shardkv-" + gid + "-" + me + "-gc-" + oldGid,
                        () -> gcOneGroup(oldGid, configNum, shardIds));
                workers.add(w);
            }
            if (!joinWorkers(workers)) {
                return;
            }
        }
    }

    private void gcOneGroup(int oldGid, int configNum, List<Integer> shardIds) {
        if (rf.killed() || dead || Thread.currentThread().isInterrupted() || !rf.getState().isLeader) {
            return;
        }
        ShardOperationArgs args = new ShardOperationArgs();
        args.configNum = configNum;
        args.shardIds = new ArrayList<>(shardIds);
        boolean ok = deleteShardsFromGroup(oldGid, args);
        if (!ok) {
            return;
        }
        // 旧 owner 已经确认（它的日志里会应用 GC）；自己也走日志把 GC -> NORMAL。
        configCommand(newCommand(RaftCommandType.SHARD_GC, args));
    }

    /** 在锁外有界等待一组迁移/GC worker 收敛；被 kill/中断时立刻中断所有 worker。 */
    private boolean joinWorkers(List<Thread> workers) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WORKER_JOIN_TIMEOUT_MS);
        for (Thread w : workers) {
            long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            if (remainingMs <= 0) {
                break;
            }
            try {
                w.join(remainingMs);
            } catch (InterruptedException e) {
                for (Thread t : workers) {
                    t.interrupt();
                }
                Thread.currentThread().interrupt();
                return false;
            }
        }
        if (dead || rf.killed()) {
            for (Thread t : workers) {
                t.interrupt();
            }
            return false;
        }
        return true;
    }

    /** 让旧 owner 清理已迁走的分片；轮转探测全组，避免在分区旧主的超时回包上死循环。 */
    private boolean deleteShardsFromGroup(int oldGid, ShardOperationArgs args) {
        List<String> servers = groupServersFromPrevConfig(oldGid);
        int n = servers.size();
        if (n == 0) {
            return false;
        }
        int start = Math.floorMod(groupLeaderIds.getOrDefault(oldGid, 0), n);
        for (int i = 0; i < n; i++) {
            if (rf.killed() || dead) {
                return false;
            }
            int idx = (start + i) % n;
            ClientEnd end = endFor(servers.get(idx));
            if (end == null) {
                continue;
            }
            ShardOperationReply reply = new ShardOperationReply();
            boolean ok;
            try {
                ok = end.call("ShardKV.DeleteShardsData", args, reply);
            } catch (RuntimeException e) {
                continue;
            }
            if (!ok) {
                continue;
            }
            if (OK.equals(reply.err)) {
                groupLeaderIds.put(oldGid, idx);
                return true;
            }
            // 不因 ERR_NOT_READY 提前 break：被隔离的旧主在 DeleteShardsData 内提交 SHARD_GC
            // 超时后会返回 ERR_NOT_READY，必须继续向同组真正 leader 发起清理。
        }
        groupLeaderIds.put(oldGid, (start + 1) % n);
        return false;
    }

    private ClientEnd endFor(String server) {
        try {
            return makeEnd.apply(server);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** 旧 owner 的服务器清单要查 prevConfig（leave 之后当前配置里已经没有它了）。 */
    private List<String> groupServersFromPrevConfig(int oldGid) {
        List<String> names = null;
        synchronized (mu) {
            if (prevConfig != null && prevConfig.groups != null) {
                names = prevConfig.groups.get(oldGid);
            }
            if (names == null && currentConfig != null && currentConfig.groups != null) {
                names = currentConfig.groups.get(oldGid);
            }
            if (names != null) {
                names = new ArrayList<>(names);
            }
        }
        if (names != null && !names.isEmpty()) {
            return names;
        }
        List<String> fallback = new ArrayList<>();
        for (int i = 0; i < DEFAULT_GROUP_SIZE; i++) {
            fallback.add("g" + oldGid + "-" + i);
        }
        return fallback;
    }

    /** 按状态找分片，并按 prevConfig 里的归属组分组。 */
    private Map<Integer, List<Integer>> getShardByStatusLocked(ShardStatus status) {
        Map<Integer, List<Integer>> m = new HashMap<>();
        for (int shard = 0; shard < N_SHARDS; shard++) {
            MemoryKVStateMachine sm = shards.get(shard);
            if (sm != null && sm.status == status) {
                int owner = prevConfig.shards[shard];
                if (owner != 0) {
                    m.computeIfAbsent(owner, k -> new ArrayList<>()).add(shard);
                }
            }
        }
        return m;
    }

    /** 源组：把分片数据 + 去重表交给新 owner。 */
    public void GetShardsData(ShardOperationArgs args, ShardOperationReply reply) {
        if (args == null) {
            reply.err = ERR_WRONG_GROUP;
            return;
        }
        if (!rf.getState().isLeader) {
            reply.err = ERR_WRONG_LEADER;
            return;
        }
        synchronized (mu) {
            if (currentConfig.num < args.configNum) {
                reply.err = ERR_NOT_READY;
                return;
            }
            if (currentConfig.num > args.configNum) {
                reply.err = ERR_WRONG_CONFIG;
                return;
            }
            Map<Integer, Map<String, String>> data = new HashMap<>();
            if (args.shardIds != null) {
                for (Integer sid : args.shardIds) {
                    if (sid == null || sid < 0 || sid >= N_SHARDS) {
                        continue;
                    }
                    MemoryKVStateMachine sm = shards.get(sid);
                    if (sm == null) {
                        continue;
                    }
                    // 必须是拷贝：不能把内部 map 的引用发出去（同进程测试里会被后续修改污染）。
                    data.put(sid, sm.copyData());
                }
            }
            Map<Long, LastOperationInfo> dup = new HashMap<>();
            for (Map.Entry<Long, LastOperationInfo> e : duplicateTable.entrySet()) {
                if (e.getKey() != null && e.getValue() != null) {
                    dup.put(e.getKey(), e.getValue().copy());
                }
            }
            reply.configNum = args.configNum;
            reply.shardData = data;
            reply.duplicateTable = dup;
            reply.err = OK;
        }
    }

    /** 旧组：删掉已迁走的分片数据。 */
    public void DeleteShardsData(ShardOperationArgs args, ShardOperationReply reply) {
        if (args == null) {
            reply.err = ERR_WRONG_GROUP;
            return;
        }
        if (!rf.getState().isLeader) {
            reply.err = ERR_WRONG_LEADER;
            return;
        }
        synchronized (mu) {
            if (currentConfig.num > args.configNum) {
                reply.err = OK;   // 已经处理过 / 早已推进：幂等成功
                return;
            }
            if (currentConfig.num < args.configNum) {
                reply.err = ERR_NOT_READY;
                return;
            }
        }
        // 把"删除"也变成一条 Raft 命令：只有它 apply 了才回 OK，
        // 这样新 owner 的 GC 状态不会先于旧 owner 的真正清理。
        OpReply r = configCommand(newCommand(RaftCommandType.SHARD_GC, args));
        if (r != null && OK.equals(r.err)) {
            reply.err = OK;
        } else if (r != null && ERR_WRONG_CONFIG.equals(r.err)) {
            synchronized (mu) {
                reply.err = currentConfig.num > args.configNum ? OK : ERR_NOT_READY;
            }
        } else if (!rf.getState().isLeader || rf.killed()) {
            reply.err = ERR_WRONG_LEADER;
        } else {
            reply.err = ERR_NOT_READY;
        }
        reply.configNum = args.configNum;
    }

    // ==================================================================
    // 快照
    // ==================================================================

    private void makeSnapshotLocked(int index) {
        SnapshotState st = new SnapshotState();
        st.shards = new HashMap<>();
        for (int i = 0; i < N_SHARDS; i++) {
            MemoryKVStateMachine sm = shards.get(i);
            st.shards.put(i, sm == null ? new MemoryKVStateMachine() : sm.copy());
        }
        st.duplicateTable = new HashMap<>();
        for (Map.Entry<Long, LastOperationInfo> e : duplicateTable.entrySet()) {
            if (e.getKey() != null && e.getValue() != null) {
                st.duplicateTable.put(e.getKey(), e.getValue().copy());
            }
        }
        st.currentConfig = currentConfig == null ? Config.defaultConfig() : currentConfig.copy();
        st.prevConfig = prevConfig == null ? Config.defaultConfig() : prevConfig.copy();
        st.lastApplied = index;
        byte[] data = LabGob.encode(st);
        rf.snapshot(index, data);
    }

    /** 恢复快照：必须把 10 个 shard 的状态机对象都建好（空快照也不能留下 null）。 */
    private void restoreFromSnapshot(byte[] snapshot) {
        if (snapshot == null || snapshot.length == 0) {
            return;
        }
        SnapshotState st;
        try {
            st = LabGob.decode(snapshot);
        } catch (RuntimeException e) {
            System.err.println("[shardkv " + gid + "-" + me + "] decode snapshot failed: " + e);
            return;
        }
        if (st == null) {
            return;
        }
        Map<Integer, MemoryKVStateMachine> restored = new HashMap<>();
        if (st.shards != null) {
            for (Map.Entry<Integer, MemoryKVStateMachine> e : st.shards.entrySet()) {
                Integer k = e.getKey();
                if (k == null || k < 0 || k >= N_SHARDS) {
                    continue;
                }
                MemoryKVStateMachine sm = e.getValue();
                if (sm == null) {
                    sm = new MemoryKVStateMachine();
                }
                if (sm.status == null) {
                    sm.status = ShardStatus.NORMAL;
                }
                restored.put(k, sm);
            }
        }
        for (int i = 0; i < N_SHARDS; i++) {
            restored.computeIfAbsent(i, k -> new MemoryKVStateMachine());
        }
        shards = restored;

        Map<Long, LastOperationInfo> restoredDup = new HashMap<>();
        if (st.duplicateTable != null) {
            for (Map.Entry<Long, LastOperationInfo> e : st.duplicateTable.entrySet()) {
                if (e.getKey() == null || e.getValue() == null) {
                    continue;
                }
                LastOperationInfo info = e.getValue();
                if (info.reply == null) {
                    info.reply = new OpReply();
                }
                restoredDup.put(e.getKey(), info);
            }
        }
        duplicateTable = restoredDup;

        currentConfig = st.currentConfig == null ? Config.defaultConfig() : st.currentConfig;
        prevConfig = st.prevConfig == null ? Config.defaultConfig() : st.prevConfig;
        lastApplied = st.lastApplied;
    }

    private static OpReply copyReply(OpReply r) {
        OpReply c = new OpReply();
        if (r != null) {
            c.err = r.err;
            c.value = r.value == null ? "" : r.value;
        }
        return c;
    }
}
