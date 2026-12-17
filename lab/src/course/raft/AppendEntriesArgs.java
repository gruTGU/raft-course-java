package course.raft;

import java.io.Serializable;
import java.util.List;

/** Raft.AppendEntries 的请求参数：既当心跳，也当日志同步。 */
public class AppendEntriesArgs implements Serializable {

    private static final long serialVersionUID = 1L;

    public int term;
    public int leaderId;

    /** 用来"探测"匹配点。 */
    public int prevLogIndex;
    public int prevLogTerm;
    public List<LogEntry> entries;

    /** 用来推进 follower 的 commitIndex。 */
    public int leaderCommit;

    @Override
    public String toString() {
        int n = entries == null ? 0 : entries.size();
        return "Leader-" + leaderId + ", T" + term + ", Prev:[" + prevLogIndex + "]T" + prevLogTerm
                + ", (" + prevLogIndex + ", " + (prevLogIndex + n) + "], CommitIdx: " + leaderCommit;
    }
}
