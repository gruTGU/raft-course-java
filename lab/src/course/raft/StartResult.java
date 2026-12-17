package course.raft;

/** {@code raft.start(cmd)} 的返回值，对应 Go 的 {@code (index, term, isLeader)}。 */
public final class StartResult {

    public final int index;
    public final int term;
    public final boolean isLeader;

    public StartResult(int index, int term, boolean isLeader) {
        this.index = index;
        this.term = term;
        this.isLeader = isLeader;
    }

    public static final StartResult NOT_LEADER = new StartResult(0, 0, false);
}
