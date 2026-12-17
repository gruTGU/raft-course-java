package course.shardctrler;

import course.test.T;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** shardctrler 测试用例（Lab4A）。 */
public final class ShardCtrlerTests {

    private ShardCtrlerTests() {
    }

    private static Map<Integer, List<String>> group(int gid, String... servers) {
        Map<Integer, List<String>> m = new HashMap<>();
        m.put(gid, List.of(servers));
        return m;
    }

    /** 每个非 0 组负责的 shard 数差不超过 1。 */
    private static void checkBalance(T t, Config c, String phase) {
        Map<Integer, Integer> counts = c.shardCounts();
        int max = -1;
        int min = Integer.MAX_VALUE;
        for (Map.Entry<Integer, Integer> e : counts.entrySet()) {
            if (e.getKey() == 0) {
                continue;
            }
            max = Math.max(max, e.getValue());
            min = Math.min(min, e.getValue());
        }
        if (max >= 0) {
            t.check(max - min <= 1, "%s: unbalanced %s", phase, counts);
        }
        for (int gid : c.shards) {
            t.check(c.groups.containsKey(gid) || gid == 0, "%s: shard owned by unknown gid %d", phase, gid);
        }
    }

    public static void testBasic(T t) {
        int servers = 3;
        CtrlerTestConfig cfg = new CtrlerTestConfig(t, servers, false);
        try {
            t.log("Test (4A): join / leave / move / query");
            Clerk ck = cfg.makeClerk();

            Config c0 = ck.query(-1);
            t.check(c0.num == 0, "initial config num = %d, want 0", c0.num);
            t.check(c0.groups.isEmpty(), "initial config should have no groups");
            for (int gid : c0.shards) {
                t.check(gid == 0, "initial shards should all be 0");
            }

            ck.join(group(1, "g1a", "g1b", "g1c"));
            Config c1 = ck.query(-1);
            t.check(c1.num == 1, "num = %d, want 1", c1.num);
            t.check(c1.groups.size() == 1, "groups = %s", c1.groups.keySet());
            for (int gid : c1.shards) {
                t.check(gid == 1, "all shards should belong to gid 1, got %s", c1);
            }

            ck.join(group(2, "g2a", "g2b", "g2c"));
            Config c2 = ck.query(-1);
            t.check(c2.num == 2, "num = %d, want 2", c2.num);
            checkBalance(t, c2, "after join g2");

            ck.join(group(3, "g3a", "g3b", "g3c"));
            Config c3 = ck.query(-1);
            t.check(c3.num == 3, "num = %d, want 3", c3.num);
            checkBalance(t, c3, "after join g3");

            ck.leave(new ArrayList<>(List.of(3)));
            Config c4 = ck.query(-1);
            t.check(c4.num == 4, "num = %d, want 4", c4.num);
            t.check(!c4.groups.containsKey(3), "gid 3 should be removed");
            for (int gid : c4.shards) {
                t.check(gid != 3, "gid 3 still owns some shard: %s", c4);
            }

            ck.move(0, 2);
            Config c5 = ck.query(-1);
            t.check(c5.num == 5, "num = %d, want 5", c5.num);
            t.check(c5.shards[0] == 2, "move failed: %s", c5);

            // 历史配置必须不可变
            Config old = ck.query(1);
            t.check(old.num == 1, "query(1).num = %d", old.num);
            for (int gid : old.shards) {
                t.check(gid == 1, "history config was mutated: %s", old);
            }
            // num 越界 → 返回最新
            t.check(ck.query(99).num == 5, "query(99) should return latest");
        } finally {
            cfg.cleanup();
        }
    }

    public static void testMulti(T t) {
        int servers = 3;
        int clients = 3;
        CtrlerTestConfig cfg = new CtrlerTestConfig(t, servers, true);
        try {
            t.log("Test (4A): concurrent clients on unreliable network");
            CountDownLatch done = new CountDownLatch(clients);
            for (int c = 0; c < clients; c++) {
                final int gid = c + 1;
                course.util.Tasks.run(() -> {
                    try {
                        Clerk ck = cfg.makeClerk();
                        ck.join(group(gid, "s" + gid + "a", "s" + gid + "b", "s" + gid + "c"));
                    } catch (Throwable e) {
                        t.checkThreadSafe(false, "client %d join failed: %s", gid, e);
                    } finally {
                        done.countDown();
                    }
                });
            }
            try {
                t.check(done.await(120, TimeUnit.SECONDS), "concurrent joins did not finish");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            t.check(t.failure() == null, "%s", t.failure());

            Clerk reader = cfg.makeClerk();
            Config latest = reader.query(-1);
            t.check(latest.num == clients, "num = %d, want %d", latest.num, clients);
            t.check(latest.groups.size() == clients, "groups = %s", latest.groups.keySet());
            checkBalance(t, latest, "after concurrent joins");

            // 不同客户端必须看到同一份配置
            for (int i = 0; i < 3; i++) {
                Clerk ck = cfg.makeClerk();
                Config c = ck.query(-1);
                t.check(c.num == latest.num, "clients disagree on num: %d vs %d", c.num, latest.num);
                t.check(Objects.deepEquals(c.shards, latest.shards), "clients disagree on shards");
            }
        } finally {
            cfg.cleanup();
        }
    }

    public static void testSnapshotNotNeeded(T t) {
        int servers = 3;
        CtrlerTestConfig cfg = new CtrlerTestConfig(t, servers, false);
        try {
            t.log("Test (4A): 崩溃重启后配置序列仍然连续");
            Clerk ck = cfg.makeClerk();
            for (int g = 1; g <= 3; g++) {
                ck.join(group(g, "x" + g));
            }
            int numBefore = ck.query(-1).num;

            for (int i = 0; i < servers; i++) {
                cfg.crash1(i);
            }
            for (int i = 0; i < servers; i++) {
                cfg.start1(i);
                cfg.connect(i);
            }
            Clerk ck2 = cfg.makeClerk();
            int numAfter = ck2.query(-1).num;
            t.check(numAfter == numBefore, "num changed after restart: %d -> %d", numBefore, numAfter);
            checkBalance(t, ck2.query(-1), "after restart");
        } finally {
            cfg.cleanup();
        }
    }
}
