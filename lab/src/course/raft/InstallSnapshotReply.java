package course.raft;

import java.io.Serializable;

/** Raft.InstallSnapshot 的回复（只有 term，用来对齐任期）。 */
public class InstallSnapshotReply implements Serializable {

    private static final long serialVersionUID = 1L;

    public int term;

    @Override
    public String toString() {
        return "T" + term;
    }
}
