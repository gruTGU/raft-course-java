package course.shardkv;

import course.labrpc.ClientEnd;
import course.shardctrler.Config;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static course.shardkv.ShardKvCommon.*;

/**
 * 分片 KV 客户端（S7）。
 *
 * <p>路由：{@code key -> shard -> gid -> servers -> leader}。
 *
 * <p>三类失败的处理方式不同：
 * <ul>
 *   <li>{@code ErrWrongLeader/ErrTimeout/RPC 失败}：组内换下一个节点；</li>
 *   <li>{@code ErrWrongGroup}：重查配置，若仍归原组则从下一副本开始；</li>
 *   <li>组内转了一圈都不行：sleep 一下再重查配置。</li>
 * </ul>
 */
public class Clerk {

    /** 一轮失败之后、重试之前的短暂退避（错组/迁移中时避免空转打满 CPU）。 */
    private static final long RETRY_SLEEP_MS = 20L;

    private final course.shardctrler.Clerk sm;
    private Config config = Config.defaultConfig();
    private final Function<String, ClientEnd> makeEnd;
    private final Map<Integer, Integer> leaderIds = new HashMap<>();
    private final long clientId = new java.security.SecureRandom().nextLong() & Long.MAX_VALUE;
    private long seqId = 0;

    public Clerk(ClientEnd[] ctrlers, Function<String, ClientEnd> makeEnd) {
        this.sm = new course.shardctrler.Clerk(ctrlers);
        this.makeEnd = makeEnd;
    }

    public String get(String key) {
        for (;;) {
            Config c = config;
            int shard = ShardKV.key2shard(key);
            int gid = c != null && c.shards != null ? c.shards[shard] : 0;
            List<String> servers = serversFor(c, gid);
            if (servers == null) {
                refreshConfig();
                pause();
                continue;
            }

            int start = leaderIndex(gid, servers.size());
            for (int i = 0; i < servers.size(); i++) {
                int idx = (start + i) % servers.size();
                ClientEnd end = endFor(servers.get(idx));
                if (end == null) {
                    continue;
                }
                GetArgs args = new GetArgs();
                args.key = key;
                GetReply reply = new GetReply();
                boolean ok;
                try {
                    ok = end.call("ShardKV.Get", args, reply);
                } catch (RuntimeException e) {
                    ok = false;
                }
                if (!ok) {
                    continue;
                }
                if (OK.equals(reply.err) || ERR_NO_KEY.equals(reply.err)) {
                    leaderIds.put(gid, idx);
                    return reply.value == null ? "" : reply.value;
                }
                if (ERR_WRONG_GROUP.equals(reply.err)) {
                    // 落后副本也会报错组，刷新后不能总从它开始。
                    leaderIds.put(gid, (idx + 1) % servers.size());
                    break;
                }
                // ErrWrongLeader / ErrTimeout / ErrNotReady ...：组内换下一个节点。
            }
            // 一组都不行（或 ErrWrongGroup）：重查最新配置，稍作退避后重试。
            refreshConfig();
            pause();
        }
    }

    public void put(String key, String value) {
        putAppend(key, value, "Put");
    }

    public void append(String key, String value) {
        putAppend(key, value, "Append");
    }

    private void putAppend(String key, String value, String op) {
        for (;;) {
            Config c = config;
            int shard = ShardKV.key2shard(key);
            int gid = c != null && c.shards != null ? c.shards[shard] : 0;
            List<String> servers = serversFor(c, gid);
            if (servers == null) {
                refreshConfig();
                pause();
                continue;
            }

            int start = leaderIndex(gid, servers.size());
            // 重试必须携带同一个 seqId：只有成功之后才自增。
            long useSeq = seqId;
            for (int i = 0; i < servers.size(); i++) {
                int idx = (start + i) % servers.size();
                ClientEnd end = endFor(servers.get(idx));
                if (end == null) {
                    continue;
                }
                PutAppendArgs args = new PutAppendArgs();
                args.key = key;
                args.value = value;
                args.op = op;
                args.clientId = clientId;
                args.seqId = useSeq;
                PutAppendReply reply = new PutAppendReply();
                boolean ok;
                try {
                    ok = end.call("ShardKV.PutAppend", args, reply);
                } catch (RuntimeException e) {
                    ok = false;
                }
                if (!ok) {
                    continue;
                }
                if (OK.equals(reply.err)) {
                    leaderIds.put(gid, idx);
                    seqId = useSeq + 1;
                    return;
                }
                if (ERR_WRONG_GROUP.equals(reply.err)) {
                    leaderIds.put(gid, (idx + 1) % servers.size());
                    break;
                }
                // ErrWrongLeader / ErrTimeout / 其他：组内换下一个节点。
            }
            refreshConfig();
            pause();
        }
    }

    private List<String> serversFor(Config c, int gid) {
        if (c == null || gid == 0 || c.groups == null) {
            return null;
        }
        List<String> servers = c.groups.get(gid);
        if (servers == null || servers.isEmpty()) {
            return null;
        }
        return servers;
    }

    private int leaderIndex(int gid, int size) {
        Integer cached = leaderIds.get(gid);
        if (cached == null || cached < 0) {
            return 0;
        }
        return cached % size;
    }

    private ClientEnd endFor(String server) {
        try {
            return makeEnd.apply(server);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private void refreshConfig() {
        try {
            Config latest = sm.query(-1);
            if (latest != null) {
                config = latest;
            }
        } catch (RuntimeException e) {
            // 配置中心暂时不可用：保留旧配置，下一次循环再查。
        }
    }

    private static void pause() {
        try {
            Thread.sleep(RETRY_SLEEP_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
