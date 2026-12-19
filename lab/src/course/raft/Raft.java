package course.raft;

import course.labrpc.ClientEnd;
import course.labstore.Persister;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/** Raft S1 (C03): role state machine, election timer, and RequestVote handler. */
public class Raft {

    static final long ELECTION_TIMEOUT_MIN_MS = 250;
    static final long ELECTION_TIMEOUT_MAX_MS = 400;
    static final long REPLICATE_INTERVAL_MS = 40;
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

    private volatile boolean dead = false;
    private final List<Thread> tickers = new ArrayList<>();
    private final ExecutorService rpcPool;
    private final AtomicInteger rpcSeq = new AtomicInteger();

    public Raft(ClientEnd[] peers, int me, Persister persister, BlockingQueue<ApplyMsg> applyCh) {
        this.peers = peers;
        this.persister = persister;
        this.me = me;
        this.applyCh = applyCh;
        this.nextIndex = new int[peers.length];
        this.matchIndex = new int[peers.length];
        this.log = new RaftLog(INVALID_INDEX, INVALID_TERM, null, null);
        this.rpcPool = Executors.newCachedThreadPool(r -> {
            Thread th = new Thread(r, "raft-" + me + "-rpc-" + rpcSeq.incrementAndGet());
            th.setDaemon(true);
            return th;
        });
        resetElectionTimerLocked();
    }

    private void becomeFollowerLocked(int term) {
        if (term < currentTerm) {
            return;
        }
        boolean termChanged = term > currentTerm;
        if (termChanged) {
            currentTerm = term;
            votedFor = -1;
            resetElectionTimerLocked();
        }
        if (role != Role.FOLLOWER) {
            role = Role.FOLLOWER;
        }
    }

    private void becomeCandidateLocked() {
        currentTerm++;
        role = Role.CANDIDATE;
        votedFor = me;
        resetElectionTimerLocked();
    }

    private void becomeLeaderLocked() {
        if (role != Role.CANDIDATE) {
            return;
        }
        role = Role.LEADER;
        Arrays.fill(nextIndex, log.size());
        Arrays.fill(matchIndex, 0);
        matchIndex[me] = log.size() - 1;
    }

    private boolean contextLostLocked(Role r, int term) {
        return !(currentTerm == term && role == r);
    }

    public State getState() {
        synchronized (this) {
            return new State(currentTerm, role == Role.LEADER);
        }
    }

    public int getRaftStateSize() { return persister.raftStateSize(); }
    public StartResult start(Object command) { return StartResult.NOT_LEADER; }
    public void snapshot(int index, byte[] snapshot) {}

    final void resetElectionTimerLocked() {
        electionStartNanos = System.nanoTime();
        electionTimeoutMs = ELECTION_TIMEOUT_MIN_MS
                + ThreadLocalRandom.current().nextInt((int) (ELECTION_TIMEOUT_MAX_MS - ELECTION_TIMEOUT_MIN_MS));
    }

    boolean isElectionTimeoutLocked() {
        return (System.nanoTime() - electionStartNanos) / 1_000_000L >= electionTimeoutMs;
    }

    boolean isMoreUpToDateLocked(int candidateIndex, int candidateTerm) {
        int[] last = log.last();
        if (candidateTerm != last[1]) {
            return candidateTerm > last[1];
        }
        return candidateIndex >= last[0];
    }

    public void RequestVote(RequestVoteArgs args, RequestVoteReply reply) {
        synchronized (this) {
            reply.voteGranted = false;
            if (dead || args.term < currentTerm) {
                reply.term = currentTerm;
                return;
            }
            if (args.term > currentTerm) {
                becomeFollowerLocked(args.term);
            }
            reply.term = currentTerm;
            if (votedFor != -1 && votedFor != args.candidateId) {
                return;
            }
            if (!isMoreUpToDateLocked(args.lastLogIndex, args.lastLogTerm)) {
                return;
            }
            reply.voteGranted = true;
            votedFor = args.candidateId;
            resetElectionTimerLocked();
        }
    }

    public void AppendEntries(AppendEntriesArgs args, AppendEntriesReply reply) {}
    public void InstallSnapshot(InstallSnapshotArgs args, InstallSnapshotReply reply) {}

    public void kill() {
        List<Thread> toInterrupt;
        synchronized (this) {
            if (dead) return;
            dead = true;
            notifyAll();
            toInterrupt = new ArrayList<>(tickers);
        }
        for (Thread th : toInterrupt) th.interrupt();
        rpcPool.shutdownNow();
    }

    public boolean killed() { return dead; }
}
