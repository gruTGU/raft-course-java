package course.kvraft;

import course.labrpc.ClientEnd;
import course.labrpc.Network;
import course.labrpc.Server;
import course.labstore.Persister;
import course.test.T;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * kvraft 测试驱动（对齐 Go 版 kvraft/config.go 的能力）。
 *
 * <p>与早期版本的差别：连边改成了「**服务器之间**的连通矩阵」{@code link[i][j]}，
 * 客户端的 end 永远可用——这正是 Go 版的建模方式：
 * **分区只切断副本之间的通信，客户端仍然能敲任何一个副本的门**。
 *
 * <p>由此支持：{@code partition(a,b)}、{@code connectAll()}、单机 crash/restart、
 * 以及"客户端只连某一侧"（{@code makeClerk(only)}）。
 */
public class KvTestConfig {

    final T t;
    public final Network net = new Network();
    public final int n;
    public final int maxraftstate;
    public final Persister[] saved;
    public final KVServer[] servers;
    public final boolean[] connected;

    /** endNames[i][j]：副本 i 发往副本 j 的 end 名（每代重新生成）。 */
    private final String[][] endNames;
    /** link[i][j]：副本 i 能否连到副本 j。 */
    private final boolean[][] link;

    private final AtomicInteger seq = new AtomicInteger();
    /** 每个客户端创建的全部 end 名（用于"heal 之后把客户端也接回去"）。 */
    private final List<List<String>> clientEnds = new ArrayList<>();
    private int gen = 0;

    public KvTestConfig(T t, int n, boolean unreliable, int maxraftstate) {
        this.t = t;
        this.n = n;
        this.maxraftstate = maxraftstate;
        this.saved = new Persister[n];
        this.servers = new KVServer[n];
        this.connected = new boolean[n];
        this.endNames = new String[n][n];
        this.link = new boolean[n][n];
        for (int i = 0; i < n; i++) {
            saved[i] = new Persister();
            Arrays.fill(link[i], true);
            connected[i] = true;
        }
        for (int i = 0; i < n; i++) {
            start1(i);
        }
        applyLinks();
        net.setLongDelays(true);
        net.setReliable(!unreliable);
    }

    // ------------------------------------------------------------------
    // 副本起停与连边
    // ------------------------------------------------------------------

    public void start1(int i) {
        crash1(i);
        int g = ++gen;
        ClientEnd[] ends = new ClientEnd[n];
        for (int j = 0; j < n; j++) {
            String name = "s" + i + "-g" + g + "-" + j;
            endNames[i][j] = name;
            ends[j] = net.makeEnd(name);
            net.connect(name, String.valueOf(j));
        }
        servers[i] = new KVServer(ends, i, saved[i], maxraftstate);
        Server srv = net.makeServer();
        srv.addService("KVServer", servers[i]);
        srv.addService("Raft", servers[i].getRaft());
        net.addServer(String.valueOf(i), srv);
        connected[i] = true;
        applyLinks();
    }

    public void crash1(int i) {
        if (servers[i] != null) {
            servers[i].kill();
            servers[i] = null;
        }
        net.deleteServer(String.valueOf(i));
        saved[i] = saved[i].copy();
        connected[i] = false;
    }

    public void connect(int i) {
        connected[i] = true;
        for (int j = 0; j < n; j++) {
            link[i][j] = true;
            link[j][i] = true;
        }
        applyLinks();
    }

    public void disconnect(int i) {
        connected[i] = false;
        for (int j = 0; j < n; j++) {
            link[i][j] = false;
            link[j][i] = false;
        }
        applyLinks();
    }

    public void connectAll() {
        for (int i = 0; i < n; i++) {
            Arrays.fill(link[i], true);
            connected[i] = true;
        }
        applyLinks();
    }

    /** 把副本分成两组，组内互通、组间不通（客户端不受影响）。 */
    public void partition(List<Integer> a, List<Integer> b) {
        for (int i = 0; i < n; i++) {
            for (int j = 0; j < n; j++) {
                link[i][j] = a.contains(i) && a.contains(j) || b.contains(i) && b.contains(j);
            }
        }
        applyLinks();
    }

    private void applyLinks() {
        for (int i = 0; i < n; i++) {
            for (int j = 0; j < n; j++) {
                if (endNames[i][j] != null) {
                    net.enable(endNames[i][j], link[i][j]);
                }
            }
        }
    }

    // ------------------------------------------------------------------
    // 客户端
    // ------------------------------------------------------------------

    /** 连到所有副本（Go: makeClient(cfg.All())）。 */
    public Clerk makeClerk() {
        return makeClerkInternal(null);
    }

    /**
     * Go: makeClient(serverList) —— **为所有副本都建 end**，但只启用 serverList 里的那些。
     * 这样 heal 之后可以 {@link #connectAllClients()} 把客户端"接回全体"，
     * 与 Go 的 {@code ConnectClient(ck, cfg.All())} 等价。
     */
    public Clerk makeClerk(List<Integer> only) {
        return makeClerkInternal(only);
    }

    private Clerk makeClerkInternal(List<Integer> only) {
        ClientEnd[] ends = new ClientEnd[n];
        int cid = seq.incrementAndGet();
        List<String> names = new ArrayList<>();
        for (int j = 0; j < n; j++) {
            String name = "c" + cid + "-" + j;
            ends[j] = net.makeEnd(name);
            net.connect(name, String.valueOf(j));
            net.enable(name, only == null || only.contains(j));
            names.add(name);
        }
        clientEnds.add(names);
        return new Clerk(ends);
    }

    /** 等价 Go 的 ConnectClient(ck, cfg.All())：所有客户端的 end 全部放行。 */
    public void connectAllClients() {
        for (List<String> names : clientEnds) {
            for (String name : names) {
                net.enable(name, true);
            }
        }
    }

    // ------------------------------------------------------------------
    // 观测
    // ------------------------------------------------------------------

    /** 所有副本里最大的 raft state 大小。 */
    public int logSize() {
        int max = 0;
        for (Persister p : saved) {
            if (p != null) {
                max = Math.max(max, p.raftStateSize());
            }
        }
        return max;
    }

    public int maxRaftStateSize() {
        return logSize();
    }

    public int snapshotSize() {
        int max = 0;
        for (Persister p : saved) {
            if (p != null) {
                max = Math.max(max, p.snapshotSize());
            }
        }
        return max;
    }

    private long t0;
    private int rpcs0;

    public void begin(String desc) {
        t.log("%s ...", desc);
        t0 = System.nanoTime();
        rpcs0 = net.getTotalCount();
    }

    public void end() {
        double sec = (System.nanoTime() - t0) / 1e9;
        int nrpc = net.getTotalCount() - rpcs0;
        t.log("  ... Passed -- %4.1fs  %d peers %5d rpc", sec, n, nrpc);
    }

    public void cleanup() {
        for (KVServer s : servers) {
            if (s != null) {
                s.kill();
            }
        }
        net.cleanup();
    }
}