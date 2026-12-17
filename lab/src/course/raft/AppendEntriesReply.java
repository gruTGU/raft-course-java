package course.raft;

import java.io.Serializable;

/**
 * Raft.AppendEntries 的回复。
 *
 * <p>{@code conflictIndex/conflictTerm} 是"冲突加速回退"用的：
 * 让 leader 一次跳过一整个 term，而不是每轮只退一个 index。
 */
public class AppendEntriesReply implements Serializable {

    private static final long serialVersionUID = 1L;

    public int term;
    public boolean success;

    public int conflictIndex;
    public int conflictTerm;

    @Override
    public String toString() {
        return "T" + term + ", Success: " + success
                + ", Conflict: [" + conflictIndex + "]T" + conflictTerm;
    }
}
