package course.raft;

import java.io.Serializable;

/** Raft.RequestVote 的请求参数（字段必须 public，才能过网线）。 */
public class RequestVoteArgs implements Serializable {

    private static final long serialVersionUID = 1L;

    public int term;
    public int candidateId;

    public int lastLogIndex;
    public int lastLogTerm;

    @Override
    public String toString() {
        return "Candidate-" + candidateId + ", T" + term + ", Last: [" + lastLogIndex + "]T" + lastLogTerm;
    }
}
