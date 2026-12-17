package course.raft;

/** {@code raft.getState()} 的返回值，对应 Go 的 {@code (term, isLeader)}。 */
public final class State {

    public final int term;
    public final boolean isLeader;

    public State(int term, boolean isLeader) {
        this.term = term;
        this.isLeader = isLeader;
    }
}
