package course.shardkv;

import course.labrpc.ClientEnd;
import course.labrpc.Network;
import course.labrpc.Server;
import course.labstore.Persister;
import course.shardctrler.Config;
import course.shardctrler.ShardCtrler;
import course.test.T;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * shardkv 测试驱动（简化版 Go shardkv/config.go）。
 *
 * <p>拓扑：
 * <pre>
 *   1 个 shardctrler 组（3 副本）
 *   nGroups 个 shardkv 组（每组 3 副本）
 *   所有 RPC 走同一个 Network，便于统一注入丢包/分区
 * </pre>
 *
 * <p>服务名约定：{@code "g<gid>-<idx>"}；组间 RPC 用 {@link #makeEnd} 按名字取端点，
 * 与 Go 里的 {@code make_end(servername)} 语义一致。
 */
public class ShardKvTestConfig {

    public static final int GROUP_SIZE = 3;
    public static final int CTRLERS = 3;

    final T t;
    public final Network net = new Network();
    public final int nGroups;
    public final int maxraftstate;

    public final ShardCtrler[] ctrlers = new ShardCtrler[CTRLERS];
    public final Persister[] ctrlerSaved = new Persister[CTRLERS];
    public final ShardKV[][] groups;
    public final Persister[][] saved;
    private final boolean[][] up;

    private final Map<String, ClientEnd> endCache = new HashMap<>();
    private final Set<String> down = new HashSet<>();
    private final AtomicInteger seq = new AtomicInteger();
    private int generation = 0;

    public ShardKvTestConfig(T t, int nGroups, int maxraftstate, boolean unreliable) {
        this.t = t;
        this.nGroups = nGroups;
        this.maxraftstate = maxraftstate;
        this.groups = new ShardKV[nGroups + 1][GROUP_SIZE];   // gid 从 1 开始
        this.saved = new Persister[nGroups + 1][GROUP_SIZE];
        this.up = new boolean[nGroups + 1][GROUP_SIZE];

        for (int i = 0; i < CTRLERS; i++) {
            ctrlerSaved[i] = new Persister();
            startCtrler(i);
        }
        for (int gid = 1; gid <= nGroups; gid++) {
            for (int i = 0; i < GROUP_SIZE; i++) {
                saved[gid][i] = new Persister();
                startServer(gid, i);
            }
        }
        // 全部起来之后再接线（顺序很重要：startServer 会先 disable 指向自己的 end）
        for (int gid = 1; gid <= nGroups; gid++) {
            for (int i = 0; i < GROUP_SIZE; i++) {
                connect(gid, i);
            }
        }
        net.setLongDelays(true);
        net.setReliable(!unreliable);
    }

    // ------------------------------------------------------------------
    // 起停
    // ------------------------------------------------------------------

    public void startCtrler(int i) {
        crashCtrler(i);
        ClientEnd[] ends = new ClientEnd[CTRLERS];
        int g = ++generation;
        for (int j = 0; j < CTRLERS; j++) {
            String name = "ctrler" + i + "-g" + g + "-" + j;
            ends[j] = net.makeEnd(name);
            net.connect(name, "ctrler-" + j);
        }
        ctrlers[i] = new ShardCtrler(ends, i, ctrlerSaved[i]);
        Server srv = net.makeServer();
        srv.addService("ShardCtrler", ctrlers[i]);
        srv.addService("Raft", ctrlers[i].getRaft());
        net.addServer("ctrler-" + i, srv);
        net.enableServer("ctrler-" + i, true);
    }

    public void crashCtrler(int i) {
        if (ctrlers[i] != null) {
            ctrlers[i].kill();
            ctrlers[i] = null;
        }
        net.deleteServer("ctrler-" + i);
        ctrlerSaved[i] = ctrlerSaved[i].copy();
    }

    public void startServer(int gid, int i) {
        crashServer(gid, i);
        String myName = "g" + gid + "-" + i;
        ClientEnd[] ends = new ClientEnd[GROUP_SIZE];
        int g = ++generation;
        for (int j = 0; j < GROUP_SIZE; j++) {
            String name = "srv" + gid + "-" + i + "-g" + g + "-" + j;
            ends[j] = net.makeEnd(name);
            net.connect(name, "g" + gid + "-" + j);
        }
        ShardKV kv = new ShardKV(ends, i, saved[gid][i], maxraftstate, gid, ctrlerEnds(), this::makeEnd);
        groups[gid][i] = kv;

        Server srv = net.makeServer();
        srv.addService("ShardKV", kv);
        srv.addService("Raft", kv.getRaft());
        net.addServer(myName, srv);
        net.enableServer(myName, up[gid][i] && !down.contains(myName));
    }

    public void crashServer(int gid, int i) {
        if (groups[gid][i] != null) {
            groups[gid][i].kill();
            groups[gid][i] = null;
        }
        net.deleteServer("g" + gid + "-" + i);
        saved[gid][i] = saved[gid][i].copy();
    }

    public void connect(int gid, int i) {
        up[gid][i] = true;
        down.remove("g" + gid + "-" + i);
        net.enableServer("g" + gid + "-" + i, true);
    }

    public void disconnect(int gid, int i) {
        up[gid][i] = false;
        down.add("g" + gid + "-" + i);
        net.enableServer("g" + gid + "-" + i, false);
    }

    public ClientEnd[] ctrlerEnds() {
        ClientEnd[] e = new ClientEnd[CTRLERS];
        for (int j = 0; j < CTRLERS; j++) {
            String name = "ctrler-end-" + j + "-" + seq.incrementAndGet();
            e[j] = net.makeEnd(name);
            net.connect(name, "ctrler-" + j);
            net.enable(name, true);
        }
        return e;
    }

    /** 对应 Go 的 make_end(servername)：按名字拿一个到该 server 的端点。 */
    public ClientEnd makeEnd(String serverName) {
        ClientEnd e = endCache.get(serverName);
        if (e != null) {
            return e;
        }
        String name = "x-" + serverName + "-" + seq.incrementAndGet();
        e = net.makeEnd(name);
        net.connect(name, serverName);
        net.enable(name, !down.contains(serverName));
        endCache.put(serverName, e);
        return e;
    }

    public void cleanup() {
        for (ShardCtrler c : ctrlers) {
            if (c != null) {
                c.kill();
            }
        }
        for (int gid = 1; gid <= nGroups; gid++) {
            for (int i = 0; i < GROUP_SIZE; i++) {
                if (groups[gid][i] != null) {
                    groups[gid][i].kill();
                }
            }
        }
        net.cleanup();
    }

    // ------------------------------------------------------------------
    // 配置操作
    // ------------------------------------------------------------------

    public Map<Integer, List<String>> groupSpec(int... gids) {
        Map<Integer, List<String>> m = new HashMap<>();
        for (int gid : gids) {
            List<String> servers = new ArrayList<>();
            for (int i = 0; i < GROUP_SIZE; i++) {
                servers.add("g" + gid + "-" + i);
            }
            m.put(gid, servers);
        }
        return m;
    }

    public void join(int... gids) {
        new course.shardctrler.Clerk(ctrlerEnds()).join(groupSpec(gids));
    }

    public void leave(int... gids) {
        List<Integer> l = new ArrayList<>();
        for (int g : gids) {
            l.add(g);
        }
        new course.shardctrler.Clerk(ctrlerEnds()).leave(l);
    }

    public Config queryConfig(int num) {
        return new course.shardctrler.Clerk(ctrlerEnds()).query(num);
    }

    public Clerk makeClerk() {
        return new Clerk(ctrlerEnds(), this::makeEnd);
    }

    public int maxRaftStateSize() {
        int max = 0;
        for (int gid = 1; gid <= nGroups; gid++) {
            for (int i = 0; i < GROUP_SIZE; i++) {
                if (saved[gid][i] != null) {
                    max = Math.max(max, saved[gid][i].raftStateSize());
                }
            }
        }
        return max;
    }

    /** 用来生成覆盖全部 10 个分片的 key：'0'..'9' 的首字符取模后恰好是 0..9。 */
    public static List<String> keysCoveringAllShards(String suffix) {
        List<String> keys = new ArrayList<>();
        for (int d = 0; d <= 9; d++) {
            keys.add(d + suffix);
        }
        return keys;
    }
}