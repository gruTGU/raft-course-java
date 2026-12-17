package course.raft;

/** 三种角色，对应 Go 版的 {@code type Role string}。 */
public enum Role {
    FOLLOWER,
    CANDIDATE,
    LEADER;

    @Override
    public String toString() {
        return name().charAt(0) + name().substring(1).toLowerCase();
    }
}
