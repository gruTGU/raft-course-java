package course.shardkv;

import course.test.T;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * shardkv 测试用例（Lab4B）。
 *
 * <p>覆盖四条主要路径：
 * <ol>
 *   <li>{@code testStaticShards}：不迁移时的基本读写；</li>
 *   <li>{@code testJoinLeave}：加入/退出组时的分片迁移与路由切换；</li>
 *   <li>{@code testSnapshot}：快照 + 崩溃恢复；</li>
 *   <li>{@code testMissChange}：某副本错过配置变更后能自动追上。</li>
 * </ol>
 */
public final class ShardKvTests {

    private ShardKvTests() {
    }

    /** 写入 10 个分片各一个 key，再全读回来校验。 */
    private static void writeAllShards(T t, Clerk ck, Map<String, String> model, String tag) {
        for (String key : ShardKvTestConfig.keysCoveringAllShards("")) {
            String value = tag + "-" + key;
            ck.put(key, value);
            model.put(key, value);
        }
    }

    private static void checkAllShards(T t, Clerk ck, Map<String, String> model) {
        for (Map.Entry<String, String> e : model.entrySet()) {
            String got = ck.get(e.getKey());
            t.check(e.getValue().equals(got),
                    "get(%s) = %s, want %s", e.getKey(), got, e.getValue());
        }
    }

    public static void testStaticShards(T t) {
        ShardKvTestConfig cfg = new ShardKvTestConfig(t, 3, -1, false);
        try {
            t.log("Test (4B): static shards");
            cfg.join(1, 2, 3);

            Clerk ck = cfg.makeClerk();
            Map<String, String> model = new HashMap<>();
            writeAllShards(t, ck, model, "v1");
            checkAllShards(t, ck, model);

            // Append 语义
            ck.append("1", "-tail");
            model.put("1", model.get("1") + "-tail");
            checkAllShards(t, ck, model);
        } finally {
            cfg.cleanup();
        }
    }

    public static void testJoinLeave(T t) {
        ShardKvTestConfig cfg = new ShardKvTestConfig(t, 3, -1, false);
        try {
            t.log("Test (4B): join / leave with shard migration");
            cfg.join(1);

            Clerk ck = cfg.makeClerk();
            Map<String, String> model = new HashMap<>();
            writeAllShards(t, ck, model, "g1");
            checkAllShards(t, ck, model);

            // 加入组 2、3：一半以上的 shard 要迁走；读数会自动等到迁移完成
            cfg.join(1, 2, 3);
            checkAllShards(t, ck, model);

            // 加入后写入的新数据也必须路由正确
            writeAllShards(t, ck, model, "g123");
            checkAllShards(t, ck, model);

            // 退出组 3：它负责的 shard 要迁回组 1/2
            cfg.leave(3);
            checkAllShards(t, ck, model);

            // 迁移后再写一轮
            writeAllShards(t, ck, model, "afterleave");
            checkAllShards(t, ck, model);

            // 配置里不应该再有 gid 3
            var conf = cfg.queryConfig(-1);
            for (int gid : conf.shards) {
                t.check(gid != 3, "shard still assigned to gid 3: %s", conf);
            }
        } finally {
            cfg.cleanup();
        }
    }

    public static void testSnapshot(T t) {
        ShardKvTestConfig cfg = new ShardKvTestConfig(t, 2, 2000, false);
        try {
            t.log("Test (4B): snapshot and crash recovery");
            cfg.join(1, 2);

            Clerk ck = cfg.makeClerk();
            Map<String, String> model = new HashMap<>();

            for (int round = 0; round < 40; round++) {
                String key = String.valueOf((char) ('0' + (round % 10)));
                String value = "r" + round;
                ck.put(key, value);
                model.put(key, value);
            }
            checkAllShards(t, ck, model);
            t.check(cfg.maxRaftStateSize() <= 8 * 2000,
                    "raft state not trimmed: %d", cfg.maxRaftStateSize());

            // 每组崩溃一个副本再重启，数据必须还在
            for (int gid = 1; gid <= 2; gid++) {
                cfg.crashServer(gid, 2);
                cfg.startServer(gid, 2);
                cfg.connect(gid, 2);
            }
            Clerk ck2 = cfg.makeClerk();
            checkAllShards(t, ck2, model);

            // 再做一轮写入，确认恢复后的副本能正常参与共识
            writeAllShards(t, ck2, model, "aftercrash");
            checkAllShards(t, ck2, model);
        } finally {
            cfg.cleanup();
        }
    }

    public static void testMissChange(T t) {
        ShardKvTestConfig cfg = new ShardKvTestConfig(t, 3, -1, false);
        try {
            t.log("Test (4B): a replica that missed a config change catches up");
            cfg.join(1);

            Clerk ck = cfg.makeClerk();
            Map<String, String> model = new HashMap<>();
            writeAllShards(t, ck, model, "before");

            // 让组 1 的一个副本错过后续的配置变更
            cfg.crashServer(1, 2);
            cfg.join(1, 2);
            checkAllShards(t, ck, model);

            // 它回来后必须能通过日志重放 + 快照追上
            cfg.startServer(1, 2);
            cfg.connect(1, 2);

            writeAllShards(t, ck, model, "after");
            checkAllShards(t, ck, model);

            // 再崩一个（不同副本），验证新任 leader 也能正常服务
            cfg.crashServer(1, 0);
            checkAllShards(t, ck, model);
        } finally {
            cfg.cleanup();
        }
    }

    public static void testUnreliable(T t) {
        ShardKvTestConfig cfg = new ShardKvTestConfig(t, 2, -1, true);
        try {
            t.log("Test (4B): unreliable network");
            cfg.join(1, 2);
            Clerk ck = cfg.makeClerk();
            Map<String, String> model = new HashMap<>();
            writeAllShards(t, ck, model, "unreliable");
            checkAllShards(t, ck, model);
        } finally {
            cfg.cleanup();
        }
    }
}