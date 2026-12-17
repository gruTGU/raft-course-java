package course.raft;

import java.io.Serializable;

/** Raft.RequestVote 的回复。 */
public class RequestVoteReply implements Serializable {

    private static final long serialVersionUID = 1L;

    public int term;
    public boolean voteGranted;

    @Override
    public String toString() {
        return "T" + term + ", VoteGranted: " + voteGranted;
    }
}
