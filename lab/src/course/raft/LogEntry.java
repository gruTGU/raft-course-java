package course.raft;

import java.io.Serializable;

/**
 * 一条日志。{@code commandValid=false} 的条目是"哨兵条目"（见 RaftLog 注释），
 * 永远不会被投递给应用层。
 *
 * <p>必须 {@link Serializable}：它会被写进持久化状态，也会随 AppendEntries 过网线。
 */
public class LogEntry implements Serializable {

    private static final long serialVersionUID = 1L;

    public int term;
    public boolean commandValid;
    public Object command;

    public LogEntry() {
    }

    public LogEntry(int term, boolean commandValid, Object command) {
        this.term = term;
        this.commandValid = commandValid;
        this.command = command;
    }

    @Override
    public String toString() {
        return commandValid ? "[" + term + "]" + command : "[" + term + "]<dummy>";
    }
}
