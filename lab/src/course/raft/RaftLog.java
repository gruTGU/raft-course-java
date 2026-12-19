package course.raft;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/** 带快照的 Raft 日志（S0 骨架）。 */
public class RaftLog implements Serializable {

    private static final long serialVersionUID = 1L;

    public int snapLastIdx;
    public int snapLastTerm;
    public byte[] snapshot;
    public List<LogEntry> tailLog;

    public RaftLog(int snapLastIdx, int snapLastTerm, byte[] snapshot, List<LogEntry> entries) {
        this.snapLastIdx = snapLastIdx;
        this.snapLastTerm = snapLastTerm;
        this.snapshot = snapshot;
        this.tailLog = new ArrayList<>();
        this.tailLog.add(new LogEntry(snapLastTerm, false, null));
        if (entries != null) {
            this.tailLog.addAll(entries);
        }
    }

    public static class PersistState implements Serializable {
        private static final long serialVersionUID = 1L;
        public int currentTerm;
        public int votedFor;
        public int snapLastIdx;
        public int snapLastTerm;
        public ArrayList<LogEntry> tailLog;
    }

    public void dumpTo(PersistState st) { throw new UnsupportedOperationException("TODO(S3)"); }
    public void loadFrom(PersistState st) { throw new UnsupportedOperationException("TODO(S3)"); }
    public int size() { return snapLastIdx + tailLog.size(); }
    public int idx(int logicIdx) { throw new UnsupportedOperationException("TODO(S2)"); }
    public LogEntry at(int logicIdx) { throw new UnsupportedOperationException("TODO(S2)"); }
    public int[] last() { int i = tailLog.size() - 1; return new int[]{snapLastIdx + i, tailLog.get(i).term}; }
    public int firstFor(int term) { throw new UnsupportedOperationException("TODO(S2)"); }
    public List<LogEntry> tail(int startIdx) { throw new UnsupportedOperationException("TODO(S2)"); }
    public void append(LogEntry e) { throw new UnsupportedOperationException("TODO(S2)"); }
    public void appendFrom(int logicPrevIndex, List<LogEntry> entries) { throw new UnsupportedOperationException("TODO(S2)"); }
    public void doSnapshot(int index, byte[] snap) { throw new UnsupportedOperationException("TODO(S4)"); }
    public void installSnapshot(int index, int term, byte[] snap) { throw new UnsupportedOperationException("TODO(S4)"); }
}
