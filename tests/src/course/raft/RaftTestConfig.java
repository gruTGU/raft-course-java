package course.raft;

import course.labgob.LabGob;
import course.labrpc.ClientEnd;
import course.labrpc.Network;
import course.labrpc.Server;
import course.labstore.Persister;
import course.test.T;
import course.util.Tasks;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Raft 测试驱动，对应 Go 版 raft/config.go。
 *
 * <p>职责：
 * <ul>
 *   <li>建 n 个 Raft + 模拟网络 + 每个节点的持久化目录；</li>
 *   <li>收集 applyCh，检查"不同节点在同一 index 上提交的命令必须相同"；</li>
 *   <li>提供 one/checkOneLeader/checkTerms/disconnect/crash 等原语；</li>
 *   <li>PartD：每 10 条自动做一次快照，并在重启时从快照恢复。</li>
 * </ul>
 */
public class RaftTestConfig {

    public static final int SNAPSHOT_INTERVAL = 10;
    public static final long RAFT_ELECTION_TIMEOUT_MS = 1000;

    /** 测试用快照内容：{最后一并包含的 index, 日志内容}。 */
    public static class SnapData implements Serializable {
        private static final long serialVersionUID = 1L;
        public int lastIncludedIndex;
        public List<Object> xlog;
    }

    final T t;
    public final Network net;
    public final int n;
    public final Raft[] rafts;
    public final Persister[] saved;
    public final boolean[] connected;
    public final String[][] endNames;
    public final List<Map<Integer, Object>> logs = new ArrayList<>();
    public final int[] lastApplied;
    final String[] applyErr;
    final boolean snapshot;

    private final List<Thread> appliers = new ArrayList<>();
    private volatile boolean finished;
    private int maxIndex;
    private int maxIndex0;
    private int rpcs0;
    private long bytes0;
    private long t0;

    public RaftTestConfig(T t, int n, boolean unreliable, boolean snapshot) {
        this.t = t;
        this.n = n;
        this.snapshot = snapshot;
        this.net = new Network();
        this.rafts = new Raft[n];
        this.saved = new Persister[n];
        this.connected = new boolean[n];
        this.endNames = new String[n][n];
        this.lastApplied = new int[n];
        this.applyErr = new String[n];
        for (int i = 0; i < n; i++) {
            logs.add(new HashMap<>());
            start1(i);
        }
        for (int i = 0; i < n; i++) {
            connect(i);
        }
        setUnreliable(unreliable);
        net.setLongDelays(true);
    }

    // ------------------------------------------------------------------
    // 起停
    // ------------------------------------------------------------------

    public void start1(int i) {
        crash1(i);

        for (int j = 0; j < n; j++) {
            endNames[i][j] = UUID.randomUUID().toString(); // 每代新 end，旧实例的 end 就废弃了
        }
        ClientEnd[] ends = new ClientEnd[n];
        for (int j = 0; j < n; j++) {
            ends[j] = net.makeEnd(endNames[i][j]);
            net.connect(endNames[i][j], String.valueOf(j));
        }

        lastApplied[i] = 0;
        if (saved[i] == null) {
            saved[i] = new Persister();
        } else {
            saved[i] = saved[i].copy();
            byte[] snap = saved[i].readSnapshot();
            if (snap != null && snap.length > 0) {
                String err = ingestSnap(i, snap, -1);
                if (err != null) {
                    t.fatal(err);
                }
            }
        }

        BlockingQueue<ApplyMsg> applyCh = new LinkedBlockingQueue<>();
        Raft rf = new Raft(ends, i, saved[i], applyCh);
        rafts[i] = rf;

        Thread applier = Tasks.spawnLoop("applier-" + i,
                snapshot ? () -> applierSnap(i, applyCh) : () -> applier(i, applyCh));
        appliers.add(applier);

        Server srv = net.makeServer();
        srv.addService("Raft", rf);
        net.addServer(String.valueOf(i), srv);
    }

    public void crash1(int i) {
        disconnect(i);
        net.deleteServer(String.valueOf(i));
        if (saved[i] != null) {
            saved[i] = saved[i].copy();
        }
        Raft rf = rafts[i];
        if (rf != null) {
            rf.kill();
            rafts[i] = null;
        }
    }

    public void connect(int i) {
        connected[i] = true;
        for (int j = 0; j < n; j++) {
            if (connected[j]) {
                net.enable(endNames[i][j], true);
            }
        }
        for (int j = 0; j < n; j++) {
            if (connected[j]) {
                net.enable(endNames[j][i], true);
            }
        }
    }

    public void disconnect(int i) {
        connected[i] = false;
        for (int j = 0; j < n; j++) {
            if (endNames[i] != null && endNames[i][j] != null) {
                net.enable(endNames[i][j], false);
            }
            if (endNames[j] != null && endNames[j][i] != null) {
                net.enable(endNames[j][i], false);
            }
        }
    }

    public void cleanup() {
        finished = true;
        for (Raft r : rafts) {
            if (r != null) {
                r.kill();
            }
        }
        net.cleanup();
        for (Thread th : appliers) {
            th.interrupt();
        }
    }

    // ------------------------------------------------------------------
    // applyCh 收集与校验
    // ------------------------------------------------------------------

    private String checkLogs(int i, ApplyMsg m) {
        String err = "";
        Object v = m.command;
        synchronized (logs) {
            for (int j = 0; j < n; j++) {
                Object old = logs.get(j).get(m.commandIndex);
                if (old != null && !Objects.equals(old, v)) {
                    err = "commit index=" + m.commandIndex + " server=" + i + " " + v
                            + " != server=" + j + " " + old;
                }
            }
            boolean prevOk = logs.get(i).containsKey(m.commandIndex - 1);
            logs.get(i).put(m.commandIndex, v);
            if (m.commandIndex > maxIndex) {
                maxIndex = m.commandIndex;
            }
            if (err.isEmpty() && m.commandIndex > 1 && !prevOk) {
                err = "server " + i + " apply out of order " + m.commandIndex;
            }
        }
        return err;
    }

    private void applier(int i, BlockingQueue<ApplyMsg> applyCh) {
        while (!finished) {
            ApplyMsg m;
            try {
                m = applyCh.take();
            } catch (InterruptedException e) {
                return;
            }
            if (!m.commandValid) {
                continue;
            }
            String err = checkLogs(i, m);
            if (!err.isEmpty()) {
                applyErr[i] = err;
                System.err.println("[apply error] " + err);
            }
        }
    }

    private void applierSnap(int i, BlockingQueue<ApplyMsg> applyCh) {
        while (!finished) {
            ApplyMsg m;
            try {
                m = applyCh.take();
            } catch (InterruptedException e) {
                return;
            }
            String err = "";
            if (m.snapshotValid) {
                String e = ingestSnap(i, m.snapshot, m.snapshotIndex);
                err = e == null ? "" : e;
            } else if (m.commandValid) {
                if (m.commandIndex != lastApplied[i] + 1) {
                    err = "server " + i + " apply out of order, expected "
                            + (lastApplied[i] + 1) + ", got " + m.commandIndex;
                }
                if (err.isEmpty()) {
                    err = checkLogs(i, m);
                }
                lastApplied[i] = m.commandIndex;

                if ((m.commandIndex + 1) % SNAPSHOT_INTERVAL == 0) {
                    Raft rf = rafts[i];
                    if (rf != null) {
                        SnapData sd = new SnapData();
                        sd.lastIncludedIndex = m.commandIndex;
                        sd.xlog = new ArrayList<>();
                        synchronized (logs) {
                            for (int j = 0; j <= m.commandIndex; j++) {
                                sd.xlog.add(logs.get(i).get(j));
                            }
                        }
                        rf.snapshot(m.commandIndex, LabGob.encode(sd));
                    }
                }
            }
            if (!err.isEmpty()) {
                applyErr[i] = err;
                System.err.println("[apply error] " + err);
            }
        }
    }

    private String ingestSnap(int i, byte[] snapshot, int index) {
        if (snapshot == null) {
            return "nil snapshot";
        }
        SnapData sd;
        try {
            sd = LabGob.decode(snapshot);
        } catch (RuntimeException e) {
            return "snapshot decode error: " + e.getMessage();
        }
        if (sd == null) {
            return "snapshot decode error";
        }
        if (index != -1 && index != sd.lastIncludedIndex) {
            return "server " + i + " snapshot doesn't match m.SnapshotIndex";
        }
        synchronized (logs) {
            Map<Integer, Object> m = new HashMap<>();
            for (int j = 0; j < sd.xlog.size(); j++) {
                m.put(j, sd.xlog.get(j));
            }
            logs.set(i, m);
        }
        lastApplied[i] = sd.lastIncludedIndex;
        return null;
    }

    // ------------------------------------------------------------------
    // 断言辅助
    // ------------------------------------------------------------------

    /** 必须恰好一个 leader；返回它。 */
    public int checkOneLeader() {
        for (int iter = 0; iter < 10; iter++) {
            try {
                Thread.sleep(450 + ThreadLocalRandom.current().nextInt(100));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return -1;
            }
            Map<Integer, List<Integer>> leaders = new HashMap<>();
            for (int i = 0; i < n; i++) {
                if (connected[i] && rafts[i] != null) {
                    State st = rafts[i].getState();
                    if (st.isLeader) {
                        leaders.computeIfAbsent(st.term, k -> new ArrayList<>()).add(i);
                    }
                }
            }
            int lastTermWithLeader = -1;
            for (Map.Entry<Integer, List<Integer>> e : leaders.entrySet()) {
                if (e.getValue().size() > 1) {
                    t.fatal("term %d has %d (>1) leaders", e.getKey(), e.getValue().size());
                }
                if (e.getKey() > lastTermWithLeader) {
                    lastTermWithLeader = e.getKey();
                }
            }
            if (!leaders.isEmpty()) {
                return leaders.get(lastTermWithLeader).get(0);
            }
        }
        t.fatal("expected one leader, got none");
        return -1;
    }

    public int checkTerms() {
        int term = -1;
        for (int i = 0; i < n; i++) {
            if (connected[i] && rafts[i] != null) {
                int xterm = rafts[i].getState().term;
                if (term == -1) {
                    term = xterm;
                } else if (term != xterm) {
                    t.fatal("servers disagree on term");
                }
            }
        }
        return term;
    }

    public void checkNoLeader() {
        for (int i = 0; i < n; i++) {
            if (connected[i] && rafts[i] != null && rafts[i].getState().isLeader) {
                t.fatal("expected no leader among connected servers, but %d claims to be", i);
            }
        }
    }

    /** 有多少节点认为 index 已提交？返回 {@code {count, cmd}}。 */
    public Object[] nCommitted(int index) {
        int count = 0;
        Object cmd = null;
        for (int i = 0; i < rafts.length; i++) {
            if (applyErr[i] != null) {
                t.fatal(applyErr[i]);
            }
            Object cmd1;
            synchronized (logs) {
                cmd1 = logs.get(i).get(index);
            }
            if (cmd1 != null || logs.get(i).containsKey(index)) {
                if (count > 0 && !Objects.equals(cmd, cmd1)) {
                    t.fatal("committed values do not match: index %d, %s, %s", index, cmd, cmd1);
                }
                count++;
                cmd = cmd1;
            }
        }
        return new Object[]{count, cmd};
    }

    /** 等到至少 n 个节点提交了 index。 */
    public Object waitCommit(int index, int want, int startTerm) {
        long to = 10;
        for (int iter = 0; iter < 30; iter++) {
            Object[] cur = nCommitted(index);
            if ((int) cur[0] >= want) {
                break;
            }
            try {
                Thread.sleep(to);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            if (to < 1000) {
                to *= 2;
            }
            if (startTerm > -1) {
                for (Raft r : rafts) {
                    if (r != null && r.getState().term > startTerm) {
                        return -1;
                    }
                }
            }
        }
        Object[] res = nCommitted(index);
        if ((int) res[0] < want) {
            t.fatal("only %d decided for index %d; wanted %d", res[0], index, want);
        }
        return res[1];
    }

    /** 完整地做一次共识，返回 index。 */
    public int one(Object cmd, int expectedServers, boolean retry) {
        long begin = System.nanoTime();
        int starts = 0;
        while ((System.nanoTime() - begin) / 1e9 < 10 && !finished) {
            int index = -1;
            for (int si = 0; si < n; si++) {
                starts = (starts + 1) % n;
                Raft rf = connected[starts] ? rafts[starts] : null;
                if (rf != null) {
                    StartResult res = rf.start(cmd);
                    if (res.isLeader) {
                        index = res.index;
                        break;
                    }
                }
            }
            if (index != -1) {
                long t1 = System.nanoTime();
                while ((System.nanoTime() - t1) / 1e9 < 2) {
                    Object[] r = nCommitted(index);
                    if ((int) r[0] > 0 && (int) r[0] >= expectedServers && Objects.equals(r[1], cmd)) {
                        return index;
                    }
                    try {
                        Thread.sleep(20);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
                if (!retry) {
                    t.fatal("one(%s) failed to reach agreement", cmd);
                }
            } else {
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        if (!finished) {
            t.fatal("one(%s) failed to reach agreement", cmd);
        }
        return -1;
    }

    /** 校验某个 index 上提交的确实是 cmd。 */
    public void checkOne(int index, Object cmd, int expectedServers, boolean retry) {
        Object v = waitCommit(index, expectedServers, -1);
        if (retry && !Objects.equals(v, cmd)) {
            t.fatal("wrong value committed at index %d: got %s, want %s", index, v, cmd);
        }
        if (!retry && !Objects.equals(v, cmd)) {
            t.fatal("wrong value committed at index %d: got %s, want %s", index, v, cmd);
        }
    }

    /** 某个 server 收到的 RPC 次数（TestCountPartB 用）。 */
    public int rpcCount(int server) {
        return net.getCount(String.valueOf(server));
    }

    public int rpcTotal() {
        return net.getTotalCount();
    }

    public long bytesTotal() {
        return net.getTotalBytes();
    }

    public void setUnreliable(boolean unrel) {
        net.setReliable(!unrel);
    }

    public void setLongReordering(boolean longrel) {
        net.setLongReordering(longrel);
    }

    public int logSize() {
        int max = 0;
        for (int i = 0; i < n; i++) {
            if (saved[i] != null) {
                max = Math.max(max, saved[i].raftStateSize());
            }
        }
        return max;
    }

    public void begin(String desc) {
        t.log("%s ...", desc);
        t0 = System.nanoTime();
        rpcs0 = rpcTotal();
        bytes0 = bytesTotal();
        maxIndex0 = maxIndex;
    }

    public void end() {
        double sec = (System.nanoTime() - t0) / 1e9;
        int nrpc = rpcTotal() - rpcs0;
        long nbytes = bytesTotal() - bytes0;
        int ncmds = maxIndex - maxIndex0;
        t.log("  ... Passed -- %4.1fs  %d peers %4d rpc %8d bytes %4d cmds",
                sec, n, nrpc, nbytes, ncmds);
    }
}