package course.raft;

import java.io.Serializable;

/** Raft.InstallSnapshot 的请求参数。 */
public class InstallSnapshotArgs implements Serializable {

    private static final long serialVersionUID = 1L;

    public int term;
    public int leaderId;

    public int lastIncludedIndex;
    public int lastIncludedTerm;

    public byte[] snapshot;

    @Override
    public String toString() {
        return "Leader-" + leaderId + ", T" + term + ", Last: [" + lastIncludedIndex + "]T" + lastIncludedTerm;
    }
}
