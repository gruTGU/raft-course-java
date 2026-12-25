package course.raft;

import course.labgob.LabGob;
import course.labrpc.ClientEnd;
import course.labstore.Persister;
import course.util.Log;
import course.util.Tasks;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/**
 * Raft：领导选举、日志复制、持久化与快照（S1–S4）。
 *
 * <p>所有可变状态都由 {@code synchronized (this)} 保护。RPC 一律在锁外发起，
 * 回包后在锁内重新检查 term/role（{@link #contextLostLocked(Role, int)}），
 * 避免迟到回包把一个旧身份的操作带到新任期里。
 */
public class Raft {

    // ==================================================================
    // §1 状态与构造
    // ==================================================================

    static final long ELECTION_TIMEOUT_MIN_MS = 250;
    static final long ELECTION_TIMEOUT_MAX_MS = 400;
    static final long REPLICATE_INTERVAL_MS = 40;
    private static final long REPLICATE_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(REPLICATE_INTERVAL_MS);
    // 重发间隔要短于选举超时，等待确认则要覆盖模拟网络最长约 2.2 秒的回包延迟。
    private static final long RETRY_NANOS = TimeUnit.MILLISECONDS.toNanos(3 * REPLICATE_INTERVAL_MS);
    private static final long REPLY_TIMEOUT_NANOS = TimeUnit.MILLISECONDS.toNanos(2500);

    static final int INVALID_TERM = 0;
    static final int INVALID_INDEX = 0;

    final ClientEnd[] peers;
    final Persister persister;
    final int me;

    Role role = Role.FOLLOWER;
    int currentTerm = 1;
    int votedFor = -1;
    RaftLog log;

    int[] nextIndex;
    int[] matchIndex;

    int commitIndex = 0;
    int lastApplied = 0;
    final BlockingQueue<ApplyMsg> applyCh;
    boolean snapPending = false;

    long electionStartNanos;
    long electionTimeoutMs;

    // 额外并发/生命周期状态（都受 this monitor 保护，dead 为 volatile）。
    private volatile boolean dead = false;
    /** apply 线程正在把消息投递给应用层；安装快照前要等它结束，避免旧命令/旧快照乱序交错。 */
    private boolean applyInProgress = false;
    /** 允许 replicationTicker 不等当前 40ms 周期提前开下一轮（start()/在途尝试收尾时置位）。 */
    private boolean replicationWakeup = false;
    /** 所有长生命周期 ticker，kill() 时逐个 interrupt。 */
    private final List<Thread> tickers = new ArrayList<>();
    // 每个 peer 正常只有一个复制请求。重发时额外保留一份慢回包，避免每次都提前取消。
    private final RequestAttempt[] inFlight;
    private final RequestAttempt[] waitingReply;
    /** 记录最近一次向各 peer 发送复制/快照 RPC 的时间，避免提前唤醒时向已同步的健康副本重复发心跳。 */
    private final long[] lastSentNanos;

    /** 一次在途复制 RPC；按对象身份识别，旧回调不能清掉新请求的标记。 */
    private static final class RequestAttempt {
        final int term;
        final long startedAt = System.nanoTime();
        Future<?> future;

        RequestAttempt(int term) {
            this.term = term;
        }

        void cancel() {
            Future<?> f = future;
            if (f != null) {
                f.cancel(true);
            }
        }
    }

    /** 本 Raft 独立的 RPC 线程池：kill() 时 shutdownNow() 能立刻打断阻塞在 ClientEnd.call 的任务。 */
    private final ExecutorService rpcPool;
    private final AtomicInteger rpcSeq = new AtomicInteger();
    /** 当前/上一场选举的拉票任务；开始新选举时取消旧任务，避免旧任期拉票线程堆积。 */
    private final List<Future<?>> voteFutures = new ArrayList<>();

    static {
        // 避免 labgob 首次编码这些内部结构时刷告警（register 只影响告警，不影响正确性）。
        LabGob.register(RaftLog.PersistState.class);
        LabGob.register(LogEntry.class);
        LabGob.register(AppendEntriesArgs.class);
        LabGob.register(AppendEntriesReply.class);
        LabGob.register(RequestVoteArgs.class);
        LabGob.register(RequestVoteReply.class);
        LabGob.register(InstallSnapshotArgs.class);
        LabGob.register(InstallSnapshotReply.class);
        LabGob.register(ApplyMsg.class);
    }

    public Raft(ClientEnd[] peers, int me, Persister persister, BlockingQueue<ApplyMsg> applyCh) {
        this.peers = peers;
        this.persister = persister;
        this.me = me;
        this.applyCh = applyCh;

        this.nextIndex = new int[peers.length];
        this.matchIndex = new int[peers.length];
        this.inFlight = new RequestAttempt[peers.length];
        this.waitingReply = new RequestAttempt[peers.length];
        this.lastSentNanos = new long[peers.length];
        this.log = new RaftLog(INVALID_INDEX, INVALID_TERM, null, null);
        this.rpcPool = Executors.newCachedThreadPool(runnable -> {
            Thread th = new Thread(runnable, "raft-" + me + "-rpc-" + rpcSeq.incrementAndGet());
            th.setDaemon(true);
            return th;
        });

        // 先恢复（term/votedFor/log/snapshot，以及 commit/lastApplied 对齐），再启动 ticker。
        readPersist(persister.readRaftState());
        resetElectionTimerLocked();

        startTicker("raft-" + me + "-election", this::electionTicker);
        startTicker("raft-" + me + "-apply", this::applicationTicker);
    }

    // ==================================================================
    // §2 角色转换与公共 API
    // ==================================================================

    /**
     * 降级为 follower。term 变大时清 votedFor 并持久化；term 相同时保留 votedFor。
     * 注意：不在此处重置选举计时器（论文 §5.2：仅在收到合法 leader 消息、发起选举或投出赞成票时重置，
     * 否则日志落后的分区节点反复发高 term 的 RequestVote 会压制健康多数派的选举，引发活锁）。
     */
    private void becomeFollowerLocked(int term) {
        if (term < currentTerm) {
            return;
        }
        boolean termChanged = term > currentTerm;
        if (termChanged) {
            currentTerm = term;
            votedFor = -1;
            Log.log(me, currentTerm, Log.TERM, "adopted higher term");
        }
        if (role == Role.LEADER) {
            // 降级后复制循环将结束，立即释放该任期尚在等待的两个请求。
            for (int peer = 0; peer < peers.length; peer++) {
                if (inFlight[peer] != null) inFlight[peer].cancel();
                if (waitingReply[peer] != null) waitingReply[peer].cancel();
                inFlight[peer] = waitingReply[peer] = null;
            }
        }
        if (termChanged || role == Role.CANDIDATE) {
            cancelVoteFuturesLocked();
        }
        if (role != Role.FOLLOWER) {
            role = Role.FOLLOWER;
        }
        if (termChanged) {
            persistLocked();
        }
    }

    /** 取消上一轮尚未返回的拉票任务，避免对断连节点的请求长期占用线程池。 */
    private void cancelVoteFuturesLocked() {
        if (voteFutures.isEmpty()) {
            return;
        }
        for (Future<?> f : voteFutures) {
            f.cancel(true);
        }
        voteFutures.clear();
    }

    /** term++，投自己一票，并重置选举计时器。 */
    private void becomeCandidateLocked() {
        currentTerm++;
        role = Role.CANDIDATE;
        votedFor = me;
        Log.log(me, currentTerm, Log.TERM, "Candidate started election, voted for self");
        resetElectionTimerLocked();
        persistLocked();
    }

    /** 只有 Candidate 能当选；初始化 nextIndex/matchIndex。 */
    private void becomeLeaderLocked() {
        if (role != Role.CANDIDATE) {
            return;
        }
        role = Role.LEADER;
        cancelVoteFuturesLocked();
        Log.log(me, currentTerm, Log.LEAD, "Become Leader (lastLog=%d)", log.size() - 1);
        Arrays.fill(nextIndex, log.size());
        Arrays.fill(matchIndex, 0);
        Arrays.fill(lastSentNanos, 0L);
        // 自己已经拥有完整日志，是多数派计算的一部分。
        matchIndex[me] = log.size() - 1;
        replicationWakeup = false;
    }

    /** 迟到的回包是否已经"不属于当年那场选举/那一届 leader"。 */
    private boolean contextLostLocked(Role r, int term) {
        return !(currentTerm == term && role == r);
    }

    public State getState() {
        synchronized (this) {
            return new State(currentTerm, role == Role.LEADER);
        }
    }

    public int getRaftStateSize() {
        return persister.raftStateSize();
    }

    /** 当前是否为 leader 且日志末尾已包含本任期条目（供上层按需追加 NO_OP 推进旧任期日志提交）。 */
    public boolean hasCurrentTermEntry() {
        synchronized (this) {
            return !dead && role == Role.LEADER && log.last()[1] == currentTerm;
        }
    }

    /** 只有 leader 能接受命令；返回追加后的 index/term。 */
    public StartResult start(Object command) {
        synchronized (this) {
            if (dead || role != Role.LEADER) {
                return StartResult.NOT_LEADER;
            }
            LogEntry entry = new LogEntry(currentTerm, true, command);
            log.append(entry);
            int index = log.size() - 1;
            matchIndex[me] = index;
            persistLocked();
            // 立刻唤醒复制 ticker，而不是死等 40ms 的下一拍（kvraft 的延迟敏感用例需要）。
            Log.log(me, currentTerm, Log.LEAD, "accepted command at index %d", index);
            replicationWakeup = true;
            notifyAll();
            return new StartResult(index, currentTerm, true);
        }
    }

    public void kill() {
        List<Thread> toInterrupt;
        synchronized (this) {
            if (dead) {
                return;
            }
            dead = true;
            notifyAll();
            toInterrupt = new ArrayList<>(tickers);
        }
        for (Thread th : toInterrupt) {
            th.interrupt();
        }
        // 打断在途 RPC 的 ClientEnd.call（Network.call 的 poll 会抛 InterruptedException 并返回 false），
        // 否则测试 cleanup 后这些缓存池任务会继续占着线程等到 60s 超时，污染后续用例。
        rpcPool.shutdownNow();
    }

    public boolean killed() {
        return dead;
    }

    // ==================================================================
    // 生命周期：ticker 登记与唤醒
    // ==================================================================

    private void startTicker(String name, Runnable body) {
        Thread th = Tasks.spawnLoop(name, () -> {
            try {
                body.run();
            } finally {
                synchronized (this) {
                    tickers.remove(Thread.currentThread());
                }
            }
        });
        synchronized (this) {
            if (dead) {
                th.interrupt();
                return;
            }
            tickers.add(th);
        }
    }

    private void startReplicationLoop(int term) {
        startTicker("raft-" + me + "-replicate-T" + term, () -> replicationTicker(term));
    }

    /** 提交一个短 RPC 任务到本 Raft 的线程池（不接受新任务说明已经被 kill）。 */
    private Future<?> runRpc(Runnable task) {
        try {
            return rpcPool.submit(task);
        } catch (RejectedExecutionException ignored) {
            // kill() 已 shutdown：丢弃即可。
            return null;
        }
    }

    /**
     * 在复制循环中检查是否需要重发。保留最早那条慢请求直到收到确认或等到上限，
     * 其间只轮换较新的请求，确保持续慢回包时仍有一次调用能等到结果。
     */
    private boolean readyToSendLocked(int peer) {
        long now = System.nanoTime();
        RequestAttempt slow = waitingReply[peer];
        if (slow != null && now - slow.startedAt >= REPLY_TIMEOUT_NANOS) {
            slow.cancel();
            waitingReply[peer] = null;
        }
        RequestAttempt pending = inFlight[peer];
        if (pending == null) {
            return true;
        }
        if (now - pending.startedAt < RETRY_NANOS) {
            return false;
        }
        if (waitingReply[peer] == null) {
            waitingReply[peer] = pending;
        } else {
            pending.cancel();
        }
        inFlight[peer] = null;
        return true;
    }

    /** 回包只能释放自己的位置，不能清除后发的请求。 */
    private void finishPeerRequest(int peer, RequestAttempt attempt, boolean gotReply) {
        synchronized (this) {
            if (waitingReply[peer] == attempt) {
                waitingReply[peer] = null;
            } else if (inFlight[peer] == attempt) {
                inFlight[peer] = null;
            } else {
                return;
            }
            if (dead || contextLostLocked(Role.LEADER, attempt.term)) {
                return;
            }
            // 仅在收到有效回包且该 peer 仍有滞后日志（例如冲突回退/分批追赶）时提前唤醒；
            // 断连/丢包（!gotReply）交由常规 40ms 心跳周期重试，避免热循环和无谓唤醒。
            if (gotReply && nextIndex[peer] < log.size()) {
                replicationWakeup = true;
                notifyAll();
            }
        }
    }

    // ==================================================================
    // §3 选举
    // ==================================================================

    final void resetElectionTimerLocked() {
        electionStartNanos = System.nanoTime();
        electionTimeoutMs = ELECTION_TIMEOUT_MIN_MS
                + ThreadLocalRandom.current().nextInt((int) (ELECTION_TIMEOUT_MAX_MS - ELECTION_TIMEOUT_MIN_MS));
    }

    boolean isElectionTimeoutLocked() {
        return (System.nanoTime() - electionStartNanos) / 1_000_000L >= electionTimeoutMs;
    }

    /**
     * 候选人的最后一条日志是否至少和我一样新（term 大者优先；term 相同则 index 大者优先）。
     * 注意：返回 true 表示"可以给他投票"；返回 false 表示他落后，应拒绝。
     */
    boolean isMoreUpToDateLocked(int candidateIndex, int candidateTerm) {
        int[] last = log.last();
        if (candidateTerm != last[1]) {
            return candidateTerm > last[1];
        }
        return candidateIndex >= last[0];
    }

    /** RPC handler：Raft.RequestVote */
    public void RequestVote(RequestVoteArgs args, RequestVoteReply reply) {
        synchronized (this) {
            reply.voteGranted = false;
            if (dead) {
                reply.term = currentTerm;
                return;
            }
            if (args.term < currentTerm) {
                reply.term = currentTerm;
                return;
            }
            if (args.term > currentTerm) {
                becomeFollowerLocked(args.term);
            }
            reply.term = currentTerm;
            // 同一任期内只投一票；对同一候选人的重试保持幂等（丢回包时对端可能重发）。
            if (votedFor != -1 && votedFor != args.candidateId) {
                Log.log(me, currentTerm, Log.VOTE, "Vote denied to S%d (already voted for S%d)",
                        args.candidateId, votedFor);
                return;
            }
            if (!isMoreUpToDateLocked(args.lastLogIndex, args.lastLogTerm)) {
                Log.log(me, currentTerm, Log.VOTE, "Vote denied to S%d (log outdated)", args.candidateId);
                return;
            }
            reply.voteGranted = true;
            votedFor = args.candidateId;
            Log.log(me, currentTerm, Log.VOTE, "Vote granted to S%d", args.candidateId);
            persistLocked();
            resetElectionTimerLocked();
        }
    }

    void startElection(int term) {
        RequestVoteArgs args = new RequestVoteArgs();
        AtomicInteger votes = new AtomicInteger(1);
        int majority = peers.length / 2 + 1;
        boolean wonNow = false;
        List<Future<?>> staleVotes;

        synchronized (this) {
            if (dead || contextLostLocked(Role.CANDIDATE, term)) {
                return;
            }
            // 前一任期还在途、可能被 longDelays 拖 7s 的拉票任务先取消，避免跨任期累积线程。
            staleVotes = new ArrayList<>(voteFutures);
            voteFutures.clear();
            args.term = term;
            args.candidateId = me;
            int[] last = log.last();
            args.lastLogIndex = last[0];
            args.lastLogTerm = last[1];
            if (votes.get() >= majority) { // 单节点集群
                becomeLeaderLocked();
                wonNow = true;
            }
        }
        for (Future<?> f : staleVotes) {
            f.cancel(true);
        }
        if (wonNow) {
            startReplicationLoop(term);
            return;
        }

        for (int p = 0; p < peers.length; p++) {
            if (p == me) {
                continue;
            }
            final int peer = p;
            Future<?> voteTask = runRpc(() -> requestVoteFromPeer(peer, term, args, votes, majority));
            if (voteTask != null) {
                synchronized (this) {
                    voteFutures.add(voteTask);
                }
            }
        }
    }

    private void requestVoteFromPeer(int peer, int term, RequestVoteArgs args,
                                     AtomicInteger votes, int majority) {
        RequestVoteReply reply = new RequestVoteReply();
        boolean ok = peers[peer].call("Raft.RequestVote", args, reply);
        if (!ok) {
            return;
        }
        boolean won = false;
        synchronized (this) {
            if (dead) {
                return;
            }
            if (reply.term > currentTerm) {
                becomeFollowerLocked(reply.term);
                return;
            }
            if (contextLostLocked(Role.CANDIDATE, term)) {
                return;
            }
            if (reply.term != currentTerm || !reply.voteGranted) {
                return;
            }
            if (votes.incrementAndGet() >= majority) {
                becomeLeaderLocked();
                won = true;
            }
        }
        if (won) {
            startReplicationLoop(term);
        }
    }

    private void electionTicker() {
        while (!killed()) {
            int electionTerm = -1;
            synchronized (this) {
                if (!killed() && role != Role.LEADER && isElectionTimeoutLocked()) {
                    becomeCandidateLocked();
                    electionTerm = currentTerm;
                }
            }
            if (electionTerm != -1) {
                startElection(electionTerm);
            }
            try {
                Thread.sleep(50 + ThreadLocalRandom.current().nextInt(301));
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    // ==================================================================
    // §4 日志复制
    // ==================================================================

    /** RPC handler：Raft.AppendEntries */
    public void AppendEntries(AppendEntriesArgs args, AppendEntriesReply reply) {
        synchronized (this) {
            reply.success = false;
            reply.conflictIndex = 0;
            reply.conflictTerm = INVALID_TERM;
            if (dead) {
                reply.term = currentTerm;
                return;
            }
            if (args.term < currentTerm) {
                reply.term = currentTerm;
                return;
            }
            // 注意是 >=：同 term 的 Candidate（甚至异常情况下另一个自称 leader）也要降级。
            if (args.term >= currentTerm) {
                becomeFollowerLocked(args.term);
            }
            reply.term = currentTerm;
            // 只要收到了当前/更高任期的合法 leader 消息，就续命选举计时器（即使日志不匹配）。
            resetElectionTimerLocked();

            List<LogEntry> entries = args.entries == null ? new ArrayList<>() : args.entries;

            // ① 我太短：prevLogIndex 超出我的末尾。
            if (args.prevLogIndex >= log.size()) {
                reply.conflictTerm = INVALID_TERM;
                reply.conflictIndex = log.size();
                Log.log(me, currentTerm, Log.LOG2, "<- S%d reject prev=%d >= size=%d",
                        args.leaderId, args.prevLogIndex, log.size());
                return;
            }

            int mergePrevIdx = args.prevLogIndex;
            List<LogEntry> mergeEntries = entries;

            // ② prevLogIndex 落在本地快照内：若 entries 覆盖到 snapLastIdx 及之后，
            //    校验 snapLastIdx 处 term 与快照哨兵一致后直接切片合并尾部（无需扩展协议字段）；
            //    否则（迟到的短 AE 或不匹配）按快照边界拒绝。
            if (args.prevLogIndex < log.snapLastIdx) {
                int lastNew = args.prevLogIndex + entries.size();
                if (lastNew < log.snapLastIdx) {
                    reply.conflictTerm = log.snapLastTerm;
                    reply.conflictIndex = log.snapLastIdx;
                    Log.log(me, currentTerm, Log.LOG2, "<- S%d reject stale prev=%d < snap=%d",
                            args.leaderId, args.prevLogIndex, log.snapLastIdx);
                    return;
                }
                int overlap = log.snapLastIdx - args.prevLogIndex;
                if (entries.get(overlap - 1).term != log.snapLastTerm) {
                    reply.conflictTerm = log.snapLastTerm;
                    reply.conflictIndex = log.snapLastIdx;
                    return;
                }
                mergePrevIdx = log.snapLastIdx;
                mergeEntries = entries.subList(overlap, entries.size());
            } else {
                // ③ prevLogIndex 处 term 不一致：返回冲突 term 及它的起点，便于加速回退。
                int localPrevTerm = log.at(args.prevLogIndex).term;
                if (localPrevTerm != args.prevLogTerm) {
                    reply.conflictTerm = localPrevTerm;
                    int first = log.firstFor(localPrevTerm);
                    reply.conflictIndex = first != INVALID_INDEX ? first : 1;
                    Log.log(me, currentTerm, Log.LOG2, "<- S%d conflict at %d (T%d != T%d)",
                            args.leaderId, args.prevLogIndex, localPrevTerm, args.prevLogTerm);
                    return;
                }
            }

            // 按论文 Figure 2 的接收规则：只从第一个"同 index 不同 term"的冲突点截断并追加。
            // 不能无条件 appendFrom：网络乱序时，同 term 的旧 AE（较短的 entries）可能晚到，
            // 若它携带的条目都与本地一致，就不该删掉其后的已提交尾部。
            // （appendFrom 仍保留"强制截断并追加"的原始语义，供需要显式覆盖时使用。）
            boolean changed = log.mergeFrom(mergePrevIdx, mergeEntries);
            if (changed) {
                persistLocked();
                Log.log(me, currentTerm, Log.LOG2, "<- S%d merged (%d, %d]",
                        args.leaderId, mergePrevIdx, mergePrevIdx + mergeEntries.size());
            }
            reply.success = true;

            int lastNew = args.prevLogIndex + entries.size();
            int newCommit = Math.min(args.leaderCommit, lastNew);
            if (newCommit > commitIndex) {
                commitIndex = newCommit;
                Log.log(me, currentTerm, Log.CMIT, "follower commitIndex -> %d", commitIndex);
                notifyAll();
            }
        }
    }

    /**
     * 给每个 peer 发一轮 AppendEntries / InstallSnapshot。返回 false 表示当前已不是该 term 的 leader。
     *
     * @param heartbeatTick true 表示到了 40ms 心跳拍，给所有可发送 peer 发包；
     *                      false 表示提前唤醒，只给确有未复制日志或已满心跳间隔的 peer 发包。
     */
    boolean startReplication(int term, boolean heartbeatTick) {
        synchronized (this) {
            if (dead || contextLostLocked(Role.LEADER, term)) {
                return false;
            }
            matchIndex[me] = log.size() - 1;
            final int lastIndex = log.size() - 1;
            final long now = System.nanoTime();
            for (int p = 0; p < peers.length; p++) {
                if (p == me) {
                    continue;
                }
                final int peer = p;
                if (nextIndex[peer] < 1) {
                    nextIndex[peer] = 1;
                }
                if (nextIndex[peer] > log.size()) {
                    nextIndex[peer] = log.size();
                }
                boolean hasNewEntries = nextIndex[peer] < log.size();
                boolean dueForHeartbeat = heartbeatTick || lastSentNanos[peer] == 0L
                        || (now - lastSentNanos[peer]) >= REPLICATE_INTERVAL_NANOS;
                if (!hasNewEntries && !dueForHeartbeat) {
                    continue;
                }
                if (!readyToSendLocked(peer)) {
                    continue;
                }
                int prevIdx = nextIndex[peer] - 1;
                lastSentNanos[peer] = now;

                if (prevIdx < log.snapLastIdx) {
                    // follower 需要的条目已经被我裁掉 → 发快照。
                    InstallSnapshotArgs ia = new InstallSnapshotArgs();
                    ia.term = term;
                    ia.leaderId = me;
                    ia.lastIncludedIndex = log.snapLastIdx;
                    ia.lastIncludedTerm = log.snapLastTerm;
                    ia.snapshot = log.snapshot;
                    Log.log(me, term, Log.SNAP, "-> S%d InstallSnapshot lastIdx=%d T%d",
                            peer, ia.lastIncludedIndex, ia.lastIncludedTerm);
                    startPeerRequestLocked(peer, term, () -> installSnapshotToPeer(peer, term, ia));
                    continue;
                }

                int prevTerm = log.at(prevIdx).term;
                AppendEntriesArgs args = new AppendEntriesArgs();
                args.term = term;
                args.leaderId = me;
                args.prevLogIndex = prevIdx;
                args.prevLogTerm = prevTerm;
                args.entries = log.tail(prevIdx + 1);
                args.leaderCommit = commitIndex;
                if (!args.entries.isEmpty()) {
                    Log.log(me, term, Log.LOG1, "-> S%d AE prev=%d (%d entries) cmt=%d",
                            peer, prevIdx, args.entries.size(), commitIndex);
                }
                startPeerRequestLocked(peer, term, () -> appendEntriesToPeer(peer, term, args));
            }
            // 让"自己"的 matchIndex 变化立即参与多数派判定（单节点时可直接提交本任期条目）。
            if (lastIndex >= 0) {
                advanceCommitIndexLocked(term);
            }
            return true;
        }
    }

    /** 日志复制和快照共用同一套重发与超时规则，RPC 在工作线程中执行。 */
    private void startPeerRequestLocked(int peer, int term, BooleanSupplier send) {
        RequestAttempt attempt = new RequestAttempt(term);
        inFlight[peer] = attempt;
        attempt.future = runRpc(() -> {
            boolean gotReply = false;
            try {
                gotReply = send.getAsBoolean();
            } finally {
                finishPeerRequest(peer, attempt, gotReply);
            }
        });
        if (attempt.future == null) {
            inFlight[peer] = null;
        }
    }

    private boolean appendEntriesToPeer(int peer, int term, AppendEntriesArgs args) {
        AppendEntriesReply reply = new AppendEntriesReply();
        boolean ok = peers[peer].call("Raft.AppendEntries", args, reply);
        if (!ok) {
            return false;
        }
        synchronized (this) {
            if (dead) {
                return true;
            }
            if (reply.term > currentTerm) {
                becomeFollowerLocked(reply.term);
                return true;
            }
            if (contextLostLocked(Role.LEADER, term)) {
                return true;
            }
            if (reply.term != currentTerm) {
                return true;
            }
            if (reply.success) {
                int lastNew = args.prevLogIndex + (args.entries == null ? 0 : args.entries.size());
                if (lastNew > matchIndex[peer]) {
                    matchIndex[peer] = lastNew;
                }
                if (matchIndex[peer] + 1 > nextIndex[peer]) {
                    nextIndex[peer] = matchIndex[peer] + 1;
                }
                advanceCommitIndexLocked(term);
            } else {
                // 只接受"针对当前 nextIndex"的失败回包；迟到的旧失败不能把已恢复的进度再拖回去。
                if (args.prevLogIndex != nextIndex[peer] - 1) {
                    return true;
                }
                int oldNext = nextIndex[peer];
                int newNext;
                if (reply.conflictTerm == INVALID_TERM) {
                    // 对端太短：直接跳到它当前末尾。
                    newNext = reply.conflictIndex;
                    if (newNext < 1) {
                        newNext = 1;
                    }
                    if (newNext >= oldNext) {
                        newNext = oldNext - 1;
                    }
                } else {
                    // term 冲突：若我这边有该 term 且起点更靠前，可直接跳到该 term 的起点；
                    // 否则退到 follower 给出的该冲突 term 的起点。两种都必须严格回退。
                    int first = log.firstFor(reply.conflictTerm);
                    if (first != INVALID_INDEX && first < oldNext) {
                        newNext = first;
                    } else {
                        newNext = reply.conflictIndex;
                    }
                    if (newNext < 1) {
                        newNext = 1;
                    }
                    if (newNext >= oldNext) {
                        newNext = oldNext - 1;
                    }
                }
                // 并行请求的迟到失败不能回退到已经确认过的日志之前。
                nextIndex[peer] = Math.max(matchIndex[peer] + 1, newNext);
            }
        }
        return true;
    }

    private boolean installSnapshotToPeer(int peer, int term, InstallSnapshotArgs args) {
        InstallSnapshotReply reply = new InstallSnapshotReply();
        boolean ok = peers[peer].call("Raft.InstallSnapshot", args, reply);
        if (!ok) {
            return false;
        }
        synchronized (this) {
            if (dead) {
                return true;
            }
            if (reply.term > currentTerm) {
                becomeFollowerLocked(reply.term);
                return true;
            }
            if (contextLostLocked(Role.LEADER, term)) {
                return true;
            }
            if (reply.term != currentTerm) {
                return true;
            }
            // 按 S4 §2.2：快照回包只更新复制进度，不在此推进 commitIndex（快照内容必然已提交）。
            if (args.lastIncludedIndex > matchIndex[peer]) {
                matchIndex[peer] = args.lastIncludedIndex;
            }
            if (matchIndex[peer] + 1 > nextIndex[peer]) {
                nextIndex[peer] = matchIndex[peer] + 1;
            }
        }
        return true;
    }

    private void replicationTicker(int term) {
        boolean heartbeatTick = true;
        while (!killed()) {
            if (!startReplication(term, heartbeatTick)) {
                return;
            }
            synchronized (this) {
                if (killed() || contextLostLocked(Role.LEADER, term)) {
                    return;
                }
                long deadline = System.nanoTime() + REPLICATE_INTERVAL_NANOS;
                // 普通 wait/notifyAll 会因 commit/apply 等无关事件提前醒来；
                // 只有 start() 新条目或有效回包仍有滞后日志时才会置位 replicationWakeup 提前开始下一轮，
                // 否则等到 40ms 心跳周期，避免"回复驱动的 RPC 风暴"（rpcBytes/RPC 计数用例）。
                while (!killed() && !contextLostLocked(Role.LEADER, term) && !replicationWakeup) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        break;
                    }
                    try {
                        wait(remaining / 1_000_000L, (int) (remaining % 1_000_000L));
                    } catch (InterruptedException e) {
                        return;
                    }
                }
                heartbeatTick = !replicationWakeup;
                replicationWakeup = false;
            }
        }
    }

    /** 多数派 matchIndex 的中位数；n 个节点排序后取下标 (n-1)/2。 */
    private int getMajorityIndexLocked() {
        int[] m = matchIndex.clone();
        Arrays.sort(m);
        return m[(m.length - 1) / 2];
    }

    /**
     * 按 Raft Figure 2 的提交规则尝试推进 commitIndex：
     * 只提交当前 term 的条目（防止 Figure 8 的旧任期条目被误判为已提交）。
     */
    private void advanceCommitIndexLocked(int term) {
        if (contextLostLocked(Role.LEADER, term)) {
            return;
        }
        int majority = getMajorityIndexLocked();
        if (majority > commitIndex && majority < log.size()
                && log.at(majority).term == currentTerm) {
            commitIndex = majority;
            Log.log(me, currentTerm, Log.CMIT, "leader commitIndex -> %d", commitIndex);
            notifyAll();
        }
    }

    // ==================================================================
    // §5 持久化
    // ==================================================================

    void persistLocked() {
        RaftLog.PersistState st = new RaftLog.PersistState();
        st.currentTerm = currentTerm;
        st.votedFor = votedFor;
        log.dumpTo(st);
        // raftstate 与 snapshot 必须一起原子保存（Persister.save 在同一把锁里克隆）。
        persister.save(LabGob.encode(st), log.snapshot);
        Log.log(me, currentTerm, Log.PERS, "saved state votedFor=%d %s", votedFor, log);
    }

    final void readPersist(byte[] data) {
        if (data == null || data.length == 0) {
            return;
        }
        RaftLog.PersistState st = LabGob.decode(data);
        if (st == null) {
            return;
        }
        currentTerm = st.currentTerm;
        votedFor = st.votedFor;
        log.loadFrom(st);
        log.snapshot = persister.readSnapshot();
        // 快照里的内容一定已经提交；重启后从快照之后继续应用，避免重复投递旧条目。
        commitIndex = Math.max(commitIndex, log.snapLastIdx);
        lastApplied = Math.max(lastApplied, log.snapLastIdx);
    }

    // ==================================================================
    // §6 日志压缩 / 快照
    // ==================================================================

    public void snapshot(int index, byte[] snapshot) {
        synchronized (this) {
            if (dead || index <= log.snapLastIdx || index > commitIndex) {
                return;
            }
            // 防御：只允许对本节点日志里存在的 index 做快照。
            if (index >= log.size()) {
                return;
            }
            log.doSnapshot(index, snapshot);
            if (lastApplied < index) {
                // 应用层只能在已经应用到 index 之后才会调用 snapshot；这里把 Raft 的游标对齐，
                // 防止应用层回调比 apply 线程更新 lastApplied 更早时产生不一致。
                lastApplied = index;
            }
            Log.log(me, currentTerm, Log.SNAP, "trimmed log to snapshot index=%d", index);
            persistLocked();
            notifyAll();
        }
    }

    /** RPC handler：Raft.InstallSnapshot */
    public void InstallSnapshot(InstallSnapshotArgs args, InstallSnapshotReply reply) {
        synchronized (this) {
            reply.term = currentTerm;
            if (dead) {
                return;
            }
            if (args.term < currentTerm) {
                return;
            }
            if (args.term >= currentTerm) {
                becomeFollowerLocked(args.term);
            }
            reply.term = currentTerm;
            resetElectionTimerLocked();
            // 幂等前置检查：避免在过期/重复快照上无谓等待 applyInProgress。
            if (log.snapLastIdx >= args.lastIncludedIndex) {
                return;
            }

            // 如果 apply 线程正把旧日志/旧快照投递给应用层，等它完成再替换日志，
            // 否则可能先投递旧命令、后投递更老的快照，破坏 applyCh 中的顺序。
            while (applyInProgress && !dead) {
                try {
                    wait(10);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                reply.term = currentTerm;
                if (args.term < currentTerm) {
                    return;
                }
            }
            if (dead) {
                return;
            }
            reply.term = currentTerm;
            if (args.term < currentTerm) {
                return;
            }
            // 幂等：等待期间可能已有更新快照安装，再次校验。
            if (log.snapLastIdx >= args.lastIncludedIndex) {
                return;
            }
            resetElectionTimerLocked();
            log.installSnapshot(args.lastIncludedIndex, args.lastIncludedTerm, args.snapshot);
            Log.log(me, currentTerm, Log.SNAP, "<- S%d installed snapshot index=%d T%d",
                    args.leaderId, args.lastIncludedIndex, args.lastIncludedTerm);
            persistLocked();

            if (args.lastIncludedIndex > lastApplied) {
                snapPending = true;
                notifyAll();
            } else {
                // 应用层已经应用过更新的状态，不再回退/重放旧快照。
                commitIndex = Math.max(commitIndex, lastApplied);
            }
        }
    }

    // ==================================================================
    // §7 应用循环
    // ==================================================================

    /** 把一条 ApplyMsg 投给应用层；应用层阻塞时也能被 kill() 及时打断。 */
    private boolean deliverApply(ApplyMsg msg) {
        while (!killed()) {
            try {
                if (applyCh.offer(msg, 50, TimeUnit.MILLISECONDS)) {
                    return true;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return false;
    }

    void applicationTicker() {
        while (!killed()) {
            ApplyMsg snapMsg = null;
            ApplyMsg[] commandMsgs = null;
            int batchEnd = -1;

            synchronized (this) {
                try {
                    while (!killed() && !snapPending && commitIndex <= lastApplied) {
                        wait();
                    }
                } catch (InterruptedException e) {
                    return;
                }
                if (killed()) {
                    return;
                }
                applyInProgress = true;

                if (snapPending) {
                    snapPending = false;
                    int snapIdx = log.snapLastIdx;
                    if (snapIdx <= lastApplied) {
                        // 应用层已经领先于这个待安装快照（例如期间应用层自己做过快照/已应用）。
                        applyInProgress = false;
                        notifyAll();
                        continue;
                    }
                    snapMsg = ApplyMsg.ofSnapshot(log.snapshot, snapIdx, log.snapLastTerm);
                } else {
                    int end = Math.min(commitIndex, log.size() - 1);
                    if (end <= lastApplied) {
                        // 正常情况下不会发生（commitIndex 永远不超过本地日志末尾，lastApplied 不超过 commitIndex）。
                        // 释放 applyInProgress 后先 notifyAll 再短暂等待，避免阻塞 InstallSnapshot。
                        applyInProgress = false;
                        notifyAll();
                        try {
                            wait(5);
                        } catch (InterruptedException e) {
                            return;
                        }
                        continue;
                    }
                    int start = lastApplied + 1;
                    List<LogEntry> entries = log.tail(start);
                    int count = end - start + 1;
                    commandMsgs = new ApplyMsg[count];
                    for (int i = 0; i < count; i++) {
                        LogEntry e = entries.get(i);
                        commandMsgs[i] = ApplyMsg.ofCommand(e.command, start + i);
                    }
                    batchEnd = end;
                }
            }

            boolean delivered = true;
            if (snapMsg != null) {
                delivered = deliverApply(snapMsg);
            } else if (commandMsgs != null) {
                for (ApplyMsg m : commandMsgs) {
                    if (!deliverApply(m)) {
                        delivered = false;
                        break;
                    }
                }
            }

            synchronized (this) {
                if (delivered) {
                    if (snapMsg != null) {
                        if (snapMsg.snapshotIndex > lastApplied) {
                            lastApplied = snapMsg.snapshotIndex;
                        }
                        if (commitIndex < lastApplied) {
                            commitIndex = lastApplied;
                        }
                        Log.log(me, currentTerm, Log.APLY, "applied snapshot index=%d", lastApplied);
                    } else if (batchEnd > lastApplied) {
                        // 发送期间 snapshot() 可能把 lastApplied 提前对齐到快照点（≤ batchEnd），
                        // 所以用 max 而不是简单的 +=，既推进到 batchEnd，又不会被回退。
                        lastApplied = batchEnd;
                        Log.log(me, currentTerm, Log.APLY, "applied up to index=%d", lastApplied);
                    }
                }
                applyInProgress = false;
                notifyAll();
            }
            if (!delivered) {
                return;
            }
        }
    }
}
