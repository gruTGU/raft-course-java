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

    public void dumpTo(PersistState st) {
        st.snapLastIdx = snapLastIdx;
        st.snapLastTerm = snapLastTerm;
        st.tailLog = new ArrayList<>(tailLog);
    }

    public void loadFrom(PersistState st) {
        if (st == null) {
            return;
        }
        snapLastIdx = st.snapLastIdx;
        snapLastTerm = st.snapLastTerm;
        tailLog = st.tailLog == null ? new ArrayList<>() : new ArrayList<>(st.tailLog);
        // 兼容/防御：持久化状态里一定带着哨兵，但不要让损坏的状态导致后续 NPE。
        if (tailLog.isEmpty()) {
            tailLog.add(new LogEntry(snapLastTerm, false, null));
        }
    }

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

    /**
     * AppendEntries 的接收端合并规则（论文 Figure 2 / §5.3）：
     * 只从第一个"同 index 不同 term"的冲突点截断并追加；如果 incoming 全部已在本地且
     * term 一致，则保留本地更长的尾部（不能因为旧 AE 晚到就删已提交的后缀）。
     *
     * <p>注意：这不改变下面的 {@link #appendFrom}（它保留"无条件截到 prev 再追加"的原始语义）。
     *
     * @return 是否真的改变了本地日志（调用方据此决定 persist）
     */
    public boolean mergeFrom(int logicPrevIndex, List<LogEntry> entries) {
        int prevPos = idx(logicPrevIndex);
        if (entries == null || entries.isEmpty()) {
            return false;
        }
        int incomingPos = 0;
        int localPos = prevPos + 1;
        // 逐条比对：term 相同即视为同一日志条目（Raft log matching property）。
        while (incomingPos < entries.size() && localPos < tailLog.size()) {
            if (tailLog.get(localPos).term != entries.get(incomingPos).term) {
                break;
            }
            incomingPos++;
            localPos++;
        }
        if (incomingPos == entries.size()) {
            // incoming 全是本地已有条目的前缀：不改日志，尤其不能截掉更长的本地尾部。
            return false;
        }
        // 要么在 localPos 处 term 冲突（截断冲突点及之后），要么本地太短（localPos == size）。
        List<LogEntry> next = new ArrayList<>(tailLog.subList(0, localPos));
        next.addAll(entries.subList(incomingPos, entries.size()));
        tailLog = next;
        return true;
    }

    /** 应用层检查点：把 index 变成新哨兵，保留其后的尾巴。 */
    public void doSnapshot(int index, byte[] snap) {
        if (index <= snapLastIdx) {
            return;
        }
        int i = idx(index);
        int newTerm = tailLog.get(i).term;
        List<LogEntry> next = new ArrayList<>(tailLog.size() - i);
        next.add(new LogEntry(newTerm, false, null));
        next.addAll(tailLog.subList(i + 1, tailLog.size()));
        snapLastIdx = index;
        snapLastTerm = newTerm;
        snapshot = snap == null ? null : snap.clone();
        tailLog = next;
    }

    /**
     * 安装 leader 的快照。
     *
     * <p>按 Raft 论文 §7：若本地日志里已有 {@code index} 且 term 与 leader 快照一致，
     * 则保留其后的尾部日志（它们与快照一致，可能包含尚未重新收到的心跳/已提交条目）；
     * 否则丢弃整个本地日志。无条件清空会在不可靠网络 + 快照安装时丢掉已经提交的尾部。
     */
    public void installSnapshot(int index, int term, byte[] snap) {
        if (index <= snapLastIdx) {
            return;
        }
        List<LogEntry> next = new ArrayList<>();
        next.add(new LogEntry(term, false, null));
        int i = index - snapLastIdx;
        if (i >= 1 && i < tailLog.size() && tailLog.get(i).term == term) {
            next.addAll(tailLog.subList(i + 1, tailLog.size()));
        }
        snapLastIdx = index;
        snapLastTerm = term;
        snapshot = snap == null ? null : snap.clone();
        tailLog = next;
    }

    @Override
    public String toString() {
        return "log[" + snapLastIdx + ", " + size() + ")";
    }
}
