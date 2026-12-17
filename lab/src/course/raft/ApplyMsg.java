package course.raft;

/**
 * 对应 Go 版 raft.ApplyMsg：Raft 向应用层投递的消息。
 *
 * <p>两种形态：
 * <ul>
 *   <li>{@code commandValid == true}：一条已提交的日志（PartB 起使用）；</li>
 *   <li>{@code snapshotValid == true}：一个快照（PartD 起使用）。</li>
 * </ul>
 */
public class ApplyMsg {

    public boolean commandValid;
    public Object command;
    public int commandIndex;

    public boolean snapshotValid;
    public byte[] snapshot;
    public int snapshotTerm;
    public int snapshotIndex;

    public static ApplyMsg ofCommand(Object command, int index) {
        ApplyMsg m = new ApplyMsg();
        m.commandValid = true;
        m.command = command;
        m.commandIndex = index;
        return m;
    }

    public static ApplyMsg ofSnapshot(byte[] snapshot, int index, int term) {
        ApplyMsg m = new ApplyMsg();
        m.snapshotValid = true;
        m.snapshot = snapshot;
        m.snapshotIndex = index;
        m.snapshotTerm = term;
        return m;
    }

    @Override
    public String toString() {
        return commandValid
                ? "ApplyMsg(cmd@" + commandIndex + "=" + command + ")"
                : "ApplyMsg(snapshot@" + snapshotIndex + "T" + snapshotTerm + ")";
    }
}
