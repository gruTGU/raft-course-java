package course.raft;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * 带快照的 Raft 日志（对应 Go 版 raft_log.go）。
 *
 * <h2>索引方案：一条"哨兵条目"</h2>
 * <pre>
 *   逻辑 index:   0 .... snapLastIdx | snapLastIdx+1 ......... size()-1
 *   tailLog 下标:              0     |        1       ......... len-1
 *                      （哨兵，term = snapLastTerm，commandValid = false）
 * </pre>
 * <ul>
 *   <li>{@code size() = snapLastIdx + tailLog.size()}；</li>
 *   <li>{@code idx(logicIdx) = logicIdx - snapLastIdx}，越界要主动抛异常（帮你早发现 bug）。</li>
 * </ul>
 *
 * <p><b>为什么要哨兵？</b> {@code AppendEntries} 要用
 * {@code log.at(prevLogIndex).term}，而 prevLogIndex 可能正好等于 snapLastIdx。
 * 有哨兵就不用在每个调用点特判快照边界。
 */
public class RaftLog implements Serializable {

    private static final long serialVersionUID = 1L;

    public int snapLastIdx;
    public int snapLastTerm;
    public byte[] snapshot;
    /** tailLog[0] 是哨兵。 */
    public List<LogEntry> tailLog;

    public RaftLog(int snapLastIdx, int snapLastTerm, byte[] snapshot, List<LogEntry> entries) {
        this.snapLastIdx = snapLastIdx;
        this.snapLastTerm = snapLastTerm;
        this.snapshot = snapshot;
        this.tailLog = new ArrayList<>();
        this.tailLog.add(new LogEntry(snapLastTerm, false, null));   // 哨兵
        if (entries != null) {
            this.tailLog.addAll(entries);
        }
    }

    /** 持久化用的扁平结构（不含 snapshot 字节，避免 raft state 膨胀）。 */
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

    // ------------------------------------------------------------------
    // 只读
    // ------------------------------------------------------------------

    public int size() {
        return snapLastIdx + tailLog.size();
    }

    public int idx(int logicIdx) {
        int i = logicIdx - snapLastIdx;
        if (i < 0 || i >= tailLog.size()) {
            throw new IllegalStateException("log index " + logicIdx
                    + " out of range [" + snapLastIdx + ", " + size() + ")");
        }
        return i;
    }

    public LogEntry at(int logicIdx) {
        return tailLog.get(idx(logicIdx));
    }

    /** @return {@code {index, term}} */
    public int[] last() {
        int i = tailLog.size() - 1;
        return new int[]{snapLastIdx + i, tailLog.get(i).term};
    }

    /** 该 term 的第一条日志 index；找不到返回 0（用于冲突加速回退）。 */
    public int firstFor(int term) {
        for (int i = 0; i < tailLog.size(); i++) {
            if (tailLog.get(i).term == term) {
                return snapLastIdx + i;
            }
        }
        return 0;
    }

    /** {@code [startIdx, size())} 的副本。 */
    public List<LogEntry> tail(int startIdx) {
        if (startIdx >= size()) {
            return new ArrayList<>();
        }
        int from = idx(startIdx);
        return new ArrayList<>(tailLog.subList(from, tailLog.size()));
    }

    // ------------------------------------------------------------------
    // 变更
    // ------------------------------------------------------------------

    public void append(LogEntry e) {
        tailLog.add(e);
    }

    /** 覆盖式写入：截断 prevIdx 之后的内容再追加（Raft 修复分歧的唯一手段）。 */
    public void appendFrom(int logicPrevIndex, List<LogEntry> entries) {
        int prevPos = idx(logicPrevIndex);
        List<LogEntry> next = new ArrayList<>(tailLog.subList(0, prevPos + 1));
        if (entries != null && !entries.isEmpty()) {
            next.addAll(entries);
        }
        tailLog = next;
    }


    public void doSnapshot(int index, byte[] snap) { throw new UnsupportedOperationException("TODO(S4)"); }
    public void installSnapshot(int index, int term, byte[] snap) { throw new UnsupportedOperationException("TODO(S4)"); }

    @Override
    public String toString() {
        return "log[" + snapLastIdx + ", " + size() + ")";
    }
}
