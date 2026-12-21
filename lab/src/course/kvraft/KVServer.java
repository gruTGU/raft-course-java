package course.kvraft;

import course.labgob.LabGob;
import course.labrpc.ClientEnd;
import course.labstore.Persister;
import course.raft.ApplyMsg;
import course.raft.Raft;
import course.raft.StartResult;
import course.raft.State;
import course.util.Tasks;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static course.kvraft.KvCommon.*;

/**
 * kvraft 服务端（S5）。
 *
 * <h2>请求三段式（Get/PutAppend 都用）</h2>
 * <pre>
 *   ① 前置检查：Put/Append 先查 duplicateTable（重复就直接返回上次结果）
 *   ② rf.start(cmd)：!isLeader → ERR_WRONG_LEADER
 *   ③ 等 notifyChans[index]（超时 500ms → ERR_TIMEOUT），然后删掉这个 waiter
 * </pre>
 *
 * <h2>applyTask</h2>
 * <pre>
 *   1. msg.commandIndex <= lastApplied → 丢弃（重复投递）
 *   2. 写操作再做一次幂等检查（同一条命令可能被不同 leader 重复写进日志）
 *   3. 应用到 stateMachine；把结果 offer 给 notifyChans[index]（仅当自己还是 leader）
 *   4. maxraftstate 超限 → 做快照（快照里必须有 duplicateTable！）
 * </pre>
 *
 * <h2>并发约定</h2>
 * <ul>
 *   <li>状态机 / 去重表 / notifyChans / lastApplied 全部由 {@code mu} 保护；</li>
 *   <li>锁顺序固定为 {@code mu → Raft monitor}（Raft 从不反向回调服务层）；</li>
 *   <li>等待结果 {@code poll(500ms)} 在锁外做，投递用无阻塞 {@code offer}；</li>
 *   <li>等待者按 index 分桶，且登记在 {@code rf.start} 的同一临界区内，
 *       这样 apply 线程不可能在"start 返回 index"与"登记 waiter"之间抢先应用；
 *       投递通知里带上实际应用的 Op，等待方做内容比对，避免日志分歧后
 *       "同 index 的另一条命令"把结果串号。</li>
 * </ul>
 */
public class KVServer {

    /** 快照内容：状态机 + 去重表。 */
    public static class SnapshotState implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        public Map<String, String> kv;
        public Map<Long, LastOperationInfo> duplicateTable;
    }

    static {
        // 日志 / 快照 / RPC 里会出现的具体类型，登记以消除 labgob 告警。
        // （注意：KvCommon 里全是编译期常量，访问它们不会触发 KvCommon 的静态初始化，
        //  所以这里（KVServer 类初始化）与 Clerk 的静态块各登记一次。）
        LabGob.register(PutAppendArgs.class);
        LabGob.register(PutAppendReply.class);
        LabGob.register(GetArgs.class);
        LabGob.register(GetReply.class);
        LabGob.register(Op.class);
        LabGob.register(OpReply.class);
        LabGob.register(LastOperationInfo.class);
        LabGob.register(SnapshotState.class);
    }

    /** 一个等 index 结果的 RPC handler 的邮箱（带启动任期与期望的 Op，用于防串号）。 */
    private static final class Waiter {
        final int startTerm;
        final Op expected;
        final BlockingQueue<Notification> ch = new LinkedBlockingQueue<>(1);

        Waiter(int startTerm, Op expected) {
            this.startTerm = startTerm;
            this.expected = expected;
        }
    }

    /** applyTask 投递给 waiter 的通知：实际被应用的命令 + 结果。 */
    private static final class Notification {
        final Op op;        // null 表示该 index 已被快照覆盖（不可能再等到）
        final OpReply reply;

        Notification(Op op, OpReply reply) {
            this.op = op;
            this.reply = reply;
        }
    }

    final int me;
    final Raft rf;
    final BlockingQueue<ApplyMsg> applyCh = new LinkedBlockingQueue<>();
    final int maxraftstate;

    final Object mu = new Object();
    int lastApplied = 0;
    MemoryKVStateMachine stateMachine = new MemoryKVStateMachine();
    final Map<Integer, List<Waiter>> notifyChans = new HashMap<>();
    final Map<Long, LastOperationInfo> duplicateTable = new HashMap<>();

    private final Thread applyThread;

    public KVServer(ClientEnd[] servers, int me, Persister persister, int maxraftstate) {
        this.me = me;
        this.maxraftstate = maxraftstate;

        // 先恢复快照，再启动 Raft / apply 线程：这样构造函数返回前状态机就已是
        // 持久化快照里的内容（Raft 的 lastApplied 也从快照位置开始，不会重放旧命令）。
        byte[] initialSnapshot = persister.readSnapshot();
        if (initialSnapshot != null && initialSnapshot.length > 0) {
            restoreFromSnapshot(initialSnapshot);
        }

        this.rf = new Raft(servers, me, persister, applyCh);
        this.applyThread = Tasks.spawnLoop("kv-" + me + "-apply", this::applyTask);
    }

    public Raft getRaft() {
        return rf;
    }

    // ------------------------------------------------------------------
    // RPC handlers
    // ------------------------------------------------------------------

    public void Get(GetArgs args, GetReply reply) {
        // 读也走 Raft：只有 committed + applied 的读才是线性一致的。
        Op op = new Op(args.key, "", OpType.GET, args.clientId, args.seqId);
        OpReply r = submit(op, false);
        reply.err = r.err;
        reply.value = r.value == null ? "" : r.value;
    }

    public void PutAppend(PutAppendArgs args, PutAppendReply reply) {
        OpType type = "Put".equals(args.op) ? OpType.PUT : OpType.APPEND;
        Op op = new Op(args.key, args.value, type, args.clientId, args.seqId);
        OpReply r = submit(op, true);
        reply.err = r.err;
    }

    /**
     * 三段式的统一实现。
     *
     * @param dedup 是否在入口做 (clientId, seqId) 重复检查（Get 不做去重）
     */
    private OpReply submit(Op op, boolean dedup) {
        Waiter waiter;
        int index;
        synchronized (mu) {
            if (dedup) {
                LastOperationInfo info = duplicateTable.get(op.clientId);
                if (info != null && op.seqId <= info.seqId) {
                    // 已经应用过的写请求（客户端超时重发）：直接复用上次结果。
                    return copyReply(info.reply);
                }
            }
            // start 与 waiter 登记放在同一临界区：applyTask 也要拿 mu，
            // 所以它不可能在我们登记之前把该 index 的消息处理掉。
            StartResult res = rf.start(op);
            if (!res.isLeader) {
                return errorReply(ERR_WRONG_LEADER);
            }
            index = res.index;
            waiter = new Waiter(res.term, op);
            notifyChans.computeIfAbsent(index, k -> new ArrayList<>(1)).add(waiter);
        }

        Notification n = null;
        try {
            n = waiter.ch.poll(CLIENT_REQUEST_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            synchronized (mu) {
                removeWaiterLocked(index, waiter);
            }
        }

        if (n == null || n.reply == null) {
            return errorReply(ERR_TIMEOUT);
        }
        if (n.op == null) {
            return copyReply(n.reply);
        }
        if (!sameOp(n.op, op)) {
            // 该 index 上最终提交的是另一条命令：让客户端立刻换 leader 重试。
            return errorReply(ERR_WRONG_LEADER);
        }
        return copyReply(n.reply);
    }

    private void removeWaiterLocked(int index, Waiter waiter) {
        List<Waiter> list = notifyChans.get(index);
        if (list == null) {
            return;
        }
        list.remove(waiter);        // Waiter 未重写 equals → 按对象身份删除
        if (list.isEmpty()) {
            notifyChans.remove(index);
        }
    }

    private static boolean sameOp(Op a, Op b) {
        if (a == b) {
            return true;
        }
        if (a == null || b == null) {
            return false;
        }
        return a.type == b.type
                && a.clientId == b.clientId
                && a.seqId == b.seqId
                && Objects.equals(a.key, b.key)
                && Objects.equals(a.value, b.value);
    }

    private static OpReply errorReply(String err) {
        OpReply r = new OpReply();
        r.err = err;
        r.value = "";
        return r;
    }

    private static OpReply copyReply(OpReply r) {
        OpReply c = new OpReply();
        if (r != null) {
            c.err = r.err;
            c.value = r.value;
        }
        return c;
    }

    // ------------------------------------------------------------------
    // apply 线程（applyCh 的唯一消费者）
    // ------------------------------------------------------------------

    private void applyTask() {
        while (!rf.killed()) {
            ApplyMsg msg;
            try {
                msg = applyCh.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (msg == null) {
                continue;
            }
            try {
                if (msg.snapshotValid) {
                    applySnapshotMsg(msg);
                } else if (msg.commandValid) {
                    applyCommandMsg(msg);
                }
            } catch (RuntimeException e) {
                // 不让 apply 线程因偶发异常静默退出（至少把栈打出来便于定位）。
                System.err.println("[kv-" + me + "] applyTask error on " + msg + ": " + e);
                e.printStackTrace(System.err);
            }
        }
    }

    private void applyCommandMsg(ApplyMsg msg) {
        synchronized (mu) {
            int index = msg.commandIndex;
            if (index <= lastApplied) {
                return;                 // 重复投递（或已被快照覆盖）
            }
            Object cmd = msg.command;
            if (!(cmd instanceof Op)) {
                // 防御：日志里出现了非 Op 命令（正常情况下不会发生）。所有副本一致地跳过。
                lastApplied = index;
                return;
            }
            Op op = (Op) cmd;
            if (op.type == null) {
                lastApplied = index;
                return;
            }

            OpReply opReply;
            if (op.type == OpType.GET) {
                String v = stateMachine.get(op.key);
                opReply = new OpReply();
                if (v == null) {
                    opReply.err = ERR_NO_KEY;
                    opReply.value = "";
                } else {
                    opReply.err = OK;
                    opReply.value = v;
                }
            } else {
                // 慢路径幂等检查（正确性保证）：同一条命令可能被不同 leader 重复写进日志。
                LastOperationInfo last = duplicateTable.get(op.clientId);
                if (last != null && op.seqId <= last.seqId) {
                    opReply = last.reply;
                } else {
                    if (op.type == OpType.PUT) {
                        stateMachine.put(op.key, op.value);
                    } else {
                        stateMachine.append(op.key, op.value);
                    }
                    opReply = new OpReply();
                    opReply.err = OK;
                    opReply.value = "";
                    LastOperationInfo info = new LastOperationInfo();
                    info.seqId = op.seqId;
                    info.reply = opReply;
                    duplicateTable.put(op.clientId, info);
                }
            }

            lastApplied = index;

            // 核对 leader 身份、任期及 Op 内容：匹配的等待者拿到真实结果，
            // 已失主或同 index 被新任期覆盖的旧等待者立刻收到 ErrWrongLeader，避免白等 500ms。
            List<Waiter> waiters = notifyChans.remove(index);
            if (waiters != null) {
                State st = rf.getState();
                Notification okNote = new Notification(op, opReply);
                Notification wrongLeaderNote = new Notification(null, errorReply(ERR_WRONG_LEADER));
                for (Waiter w : waiters) {
                    if (st.isLeader && st.term == w.startTerm && sameOp(op, w.expected)) {
                        w.ch.offer(okNote);
                    } else {
                        w.ch.offer(wrongLeaderNote);
                    }
                }
            }

            // 超限就做快照：kv + duplicateTable（去重表必须一起进快照！）。
            if (maxraftstate != -1 && rf.getRaftStateSize() >= maxraftstate) {
                makeSnapshot(index);
            }
        }
    }

    private void applySnapshotMsg(ApplyMsg msg) {
        synchronized (mu) {
            if (msg.snapshotIndex <= lastApplied) {
                return;                 // 过期 / 重复的快照
            }
            restoreFromSnapshot(msg.snapshot);
            lastApplied = msg.snapshotIndex;

            // 被快照覆盖的 index 不可能再由 apply 通知；让等待者立刻重试（而非等 500ms）。
            Iterator<Map.Entry<Integer, List<Waiter>>> it = notifyChans.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<Integer, List<Waiter>> e = it.next();
                if (e.getKey() <= msg.snapshotIndex) {
                    Notification stale = new Notification(null, null);
                    for (Waiter w : e.getValue()) {
                        w.ch.offer(stale);
                    }
                    it.remove();
                }
            }
        }
    }

    /** 调用者必须持有 mu（或此刻尚未共享：构造函数里调用）。 */
    private void makeSnapshot(int index) {
        SnapshotState st = new SnapshotState();
        st.kv = new HashMap<>(stateMachine.kv);
        st.duplicateTable = new HashMap<>(duplicateTable);
        byte[] data = LabGob.encode(st);
        rf.snapshot(index, data);
    }

    /** 调用者必须持有 mu（或此刻尚未共享：构造函数里调用）。 */
    private void restoreFromSnapshot(byte[] snapshot) {
        if (snapshot == null || snapshot.length == 0) {
            return;
        }
        SnapshotState st = LabGob.decode(snapshot);
        if (st == null) {
            return;
        }
        MemoryKVStateMachine sm = new MemoryKVStateMachine();
        if (st.kv != null) {
            sm.kv = new HashMap<>(st.kv);
        }
        stateMachine = sm;
        duplicateTable.clear();
        if (st.duplicateTable != null) {
            duplicateTable.putAll(st.duplicateTable);
        }
    }

    public void kill() {
        rf.kill();
        applyThread.interrupt();
        synchronized (mu) {
            Notification wrongLeader = new Notification(null, errorReply(ERR_WRONG_LEADER));
            for (List<Waiter> waiters : notifyChans.values()) {
                for (Waiter w : waiters) {
                    w.ch.offer(wrongLeader);
                }
            }
            notifyChans.clear();
        }
    }
}
