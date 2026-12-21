package course.shardctrler;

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
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static course.shardctrler.CtrlerCommon.*;

/**
 * 配置中心服务端（S6）。
 *
 * <p>采用与 {@code KVServer} 同构的三段式架构：
 * <ul>
 *   <li>写请求（Join/Leave/Move）在入口与 apply 两处做 {@code (clientId, seqId)} 去重；</li>
 *   <li>Query 也经过 Raft 保证线性一致读，但不参与去重表；</li>
 *   <li>{@code rf.start(op)} 与等待者登记在同一把 {@code mu} 内完成（锁顺序 {@code mu -> Raft monitor}），
 *       等待者在锁外 {@code poll(500ms)}；apply 侧核对 {@code (isLeader, startTerm, requestId)}，
 *       失主或同 index 被新任期覆盖时立刻唤醒旧等待者返回 {@code ErrWrongLeader}；</li>
 *   <li>配置序列极小，按 S6 约定不做快照，崩溃重启由 Raft 重放日志重建状态机。</li>
 * </ul>
 */
public class ShardCtrler {

    static {
        LabGob.register(JoinArgs.class);
        LabGob.register(JoinReply.class);
        LabGob.register(LeaveArgs.class);
        LabGob.register(LeaveReply.class);
        LabGob.register(MoveArgs.class);
        LabGob.register(MoveReply.class);
        LabGob.register(QueryArgs.class);
        LabGob.register(QueryReply.class);
        LabGob.register(Op.class);
        LabGob.register(OpReply.class);
        LabGob.register(LastOperationInfo.class);
        LabGob.register(OpType.class);
        LabGob.register(Config.class);
    }

    private static final class PendingRequest {
        final int startTerm;
        final long requestId;
        final BlockingQueue<OpReply> reply = new LinkedBlockingQueue<>(1);

        PendingRequest(int startTerm, long requestId) {
            this.startTerm = startTerm;
            this.requestId = requestId;
        }
    }

    final int me;
    final Raft rf;
    final BlockingQueue<ApplyMsg> applyCh = new LinkedBlockingQueue<>();
    final Object mu = new Object();

    int lastApplied = 0;
    final CtrlerStateMachine stateMachine = new CtrlerStateMachine();
    final Map<Integer, List<PendingRequest>> notifyChans = new HashMap<>();
    final Map<Long, LastOperationInfo> duplicateTable = new HashMap<>();

    private final Thread applyThread;

    public ShardCtrler(ClientEnd[] servers, int me, Persister persister) {
        this.me = me;
        this.rf = new Raft(servers, me, persister, applyCh);
        this.applyThread = Tasks.spawnLoop("ctrler-" + me + "-apply", this::applyTask);
    }

    public Raft getRaft() {
        return rf;
    }

    // ------------------------------------------------------------------
    // RPC handlers
    // ------------------------------------------------------------------

    public void Join(JoinArgs args, JoinReply reply) {
        Op op = new Op();
        op.type = OpType.JOIN;
        op.servers = copyGroups(args == null ? null : args.servers);
        op.clientId = args == null ? 0L : args.clientId;
        op.seqId = args == null ? 0L : args.seqId;
        op.requestId = newRequestId();
        reply.err = command(op, true).err;
    }

    public void Leave(LeaveArgs args, LeaveReply reply) {
        Op op = new Op();
        op.type = OpType.LEAVE;
        op.gids = new ArrayList<>();
        if (args != null && args.gids != null) {
            op.gids.addAll(args.gids);
        }
        op.clientId = args == null ? 0L : args.clientId;
        op.seqId = args == null ? 0L : args.seqId;
        op.requestId = newRequestId();
        reply.err = command(op, true).err;
    }

    public void Move(MoveArgs args, MoveReply reply) {
        Op op = new Op();
        op.type = OpType.MOVE;
        op.shard = args == null ? 0 : args.shard;
        op.gid = args == null ? 0 : args.gid;
        op.clientId = args == null ? 0L : args.clientId;
        op.seqId = args == null ? 0L : args.seqId;
        op.requestId = newRequestId();
        reply.err = command(op, true).err;
    }

    public void Query(QueryArgs args, QueryReply reply) {
        // Query 无副作用，不参与去重，但必须经 Raft 日志定序以保证线性一致。
        Op op = new Op();
        op.type = OpType.QUERY;
        op.num = args == null ? -1 : args.num;
        op.requestId = newRequestId();
        OpReply r = command(op, false);
        reply.err = r.err;
        reply.config = r.config == null ? null : r.config.copy();
    }

    private OpReply command(Op op, boolean dedup) {
        PendingRequest pending;
        int index;
        synchronized (mu) {
            if (dedup && requestDuplicatedLocked(op.clientId, op.seqId)) {
                LastOperationInfo info = duplicateTable.get(op.clientId);
                if (info != null && info.reply != null) {
                    return copyReply(info.reply);
                }
                return errorReply(OK);
            }
            StartResult res = rf.start(op);
            if (!res.isLeader) {
                return errorReply(ERR_WRONG_LEADER);
            }
            index = res.index;
            pending = new PendingRequest(res.term, op.requestId);
            notifyChans.computeIfAbsent(index, k -> new ArrayList<>(1)).add(pending);
        }

        OpReply r = null;
        try {
            r = pending.reply.poll(CLIENT_REQUEST_TIMEOUT_MS, TimeUnit.MILLISECONDS);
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

    // ------------------------------------------------------------------
    // apply 循环
    // ------------------------------------------------------------------

    private void applyTask() {
        while (!rf.killed()) {
            ApplyMsg msg;
            try {
                msg = applyCh.take();
            } catch (InterruptedException e) {
                return;
            }
            if (msg == null || !msg.commandValid) {
                continue;
            }
            if (!(msg.command instanceof Op op) || op.type == null) {
                continue;
            }
            synchronized (mu) {
                int index = msg.commandIndex;
                if (index <= lastApplied) {
                    continue;
                }
                OpReply opReply;
                if (op.type != OpType.QUERY && requestDuplicatedLocked(op.clientId, op.seqId)) {
                    LastOperationInfo info = duplicateTable.get(op.clientId);
                    opReply = info != null && info.reply != null ? copyReply(info.reply) : errorReply(OK);
                } else {
                    opReply = applyToStateMachine(op);
                    if (op.type != OpType.QUERY) {
                        LastOperationInfo info = new LastOperationInfo();
                        info.seqId = op.seqId;
                        info.reply = copyReply(opReply);
                        duplicateTable.put(op.clientId, info);
                    }
                }
                lastApplied = index;

                List<PendingRequest> waiters = notifyChans.remove(index);
                if (waiters != null) {
                    State st = rf.getState();
                    for (PendingRequest w : waiters) {
                        if (st.isLeader && st.term == w.startTerm && w.requestId == op.requestId) {
                            w.reply.offer(copyReply(opReply));
                        } else {
                            w.reply.offer(errorReply(ERR_WRONG_LEADER));
                        }
                    }
                }
            }
        }
    }

    private OpReply applyToStateMachine(Op op) {
        OpReply r = new OpReply();
        switch (op.type) {
            case JOIN -> stateMachine.join(op.servers);
            case LEAVE -> stateMachine.leave(op.gids);
            case MOVE -> stateMachine.move(op.shard, op.gid);
            case QUERY -> r.config = stateMachine.query(op.num);
        }
        r.err = OK;
        return r;
    }

    private boolean requestDuplicatedLocked(long clientId, long seqId) {
        LastOperationInfo info = duplicateTable.get(clientId);
        return info != null && seqId <= info.seqId;
    }

    private static OpReply errorReply(String err) {
        OpReply r = new OpReply();
        r.err = err;
        return r;
    }

    private static OpReply copyReply(OpReply r) {
        OpReply c = new OpReply();
        if (r != null) {
            c.err = r.err;
            c.config = r.config == null ? null : r.config.copy();
        }
        return c;
    }

    private static long newRequestId() {
        long id;
        do {
            id = ThreadLocalRandom.current().nextLong();
        } while (id == 0L);
        return id;
    }

    private static Map<Integer, List<String>> copyGroups(Map<Integer, List<String>> src) {
        Map<Integer, List<String>> dst = new HashMap<>();
        if (src == null) {
            return dst;
        }
        for (Map.Entry<Integer, List<String>> e : src.entrySet()) {
            if (e.getKey() == null) {
                continue;
            }
            List<String> list = e.getValue();
            dst.put(e.getKey(), list == null ? new ArrayList<>() : new ArrayList<>(list));
        }
        return dst;
    }

    public void kill() {
        rf.kill();
        applyThread.interrupt();
        synchronized (mu) {
            for (List<PendingRequest> waiters : notifyChans.values()) {
                for (PendingRequest w : waiters) {
                    w.reply.offer(errorReply(ERR_WRONG_LEADER));
                }
            }
            notifyChans.clear();
        }
    }
}
