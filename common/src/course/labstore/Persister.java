package course.labstore;

/**
 * 对应 Go 版 raft/persister.go：模拟磁盘。
 *
 * <p>{@link #save(byte[], byte[])} 在**同一把锁**里同时写入 raft state 与 snapshot，
 * 这是"日志裁剪位置"和"快照内容"必须严格配套的唯一保证。若分开写，
 * 崩溃后可能出现"日志已裁到 100，但快照还是 80"的错位，无法恢复。
 */
public class Persister {

    private final Object lock = new Object();
    private byte[] raftState;
    private byte[] snapshot;

    public Persister() {
    }

    public Persister copy() {
        synchronized (lock) {
            Persister np = new Persister();
            np.raftState = raftState == null ? null : raftState.clone();
            np.snapshot = snapshot == null ? null : snapshot.clone();
            return np;
        }
    }

    public byte[] readRaftState() {
        synchronized (lock) {
            return raftState == null ? null : raftState.clone();
        }
    }

    public int raftStateSize() {
        synchronized (lock) {
            return raftState == null ? 0 : raftState.length;
        }
    }

    public void save(byte[] raftState, byte[] snapshot) {
        synchronized (lock) {
            this.raftState = raftState == null ? null : raftState.clone();
            this.snapshot = snapshot == null ? null : snapshot.clone();
        }
    }

    public byte[] readSnapshot() {
        synchronized (lock) {
            return snapshot == null ? null : snapshot.clone();
        }
    }

    public int snapshotSize() {
        synchronized (lock) {
            return snapshot == null ? 0 : snapshot.length;
        }
    }
}