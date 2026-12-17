package course.raft;

import course.labrpc.ClientEnd;
import course.labstore.Persister;

import java.util.concurrent.BlockingQueue;

/** Raft 学生初始骨架（TODO S1-S4）。 */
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

    public Raft(ClientEnd[] peers, int me, Persister persister, BlockingQueue<ApplyMsg> applyCh) {
        this.peers = peers;
        this.persister = persister;
        this.me = me;
        this.applyCh = applyCh;
        this.nextIndex = new int[peers.length];
        this.matchIndex = new int[peers.length];
        this.log = new RaftLog(INVALID_INDEX, INVALID_TERM, null, null);
        // TODO(S1): initialize election timer and start electionTicker
    }

    public State getState() {
        return new State(currentTerm, false);
    }

    public int getRaftStateSize() {
        return persister.raftStateSize();
    }

    public StartResult start(Object command) {
        return StartResult.NOT_LEADER;
    }

    public void snapshot(int index, byte[] snapshot) {
        // TODO(S4)
    }

    public void RequestVote(RequestVoteArgs args, RequestVoteReply reply) {
        // TODO(S1)
    }

    public void AppendEntries(AppendEntriesArgs args, AppendEntriesReply reply) {
        // TODO(S2)
    }

    public void InstallSnapshot(InstallSnapshotArgs args, InstallSnapshotReply reply) {
        // TODO(S4)
    }

    public void kill() {
    }

    public boolean killed() {
        return false;
    }
}
