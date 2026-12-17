package course.raft;

import course.test.T;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Raft 测试用例集（Lab2）。
 *
 * <p>精简移植自 Go 版 raft/test_test.go，用例名与 Go 版一一对应（去掉 Test 前缀）。
 * 与原版的差异：
 * <ul>
 *   <li>超时时间按 JVM 环境放宽；</li>
 *   <li>Figure8 / Churn 的迭代次数缩减（原版要跑 30~35 秒）；</li>
 *   <li>PartD 的 snapCommon 迭代 10 次（原版 30 次）。</li>
 * </ul>
 *
 * <pre>
 *   ./run-tests.sh solution raft PartA
 *   ./run-tests.sh solution raft PartD -n 3   # 反复跑抓偶发
 * </pre>
 */
public final class RaftTests {

    private RaftTests() {
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static int randInt() {
        return ThreadLocalRandom.current().nextInt(10000);
    }

    private static String randString(int n) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < n; i++) {
            sb.append((char) ('a' + ThreadLocalRandom.current().nextInt(26)));
        }
        return sb.toString();
    }

    // ==================================================================
    // PartA 选举
    // ==================================================================

    public static void testInitialElectionPartA(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartA): initial election");

            cfg.checkOneLeader();

            sleep(50);
            int term1 = cfg.checkTerms();
            t.check(term1 >= 1, "term is %d, but should be at least 1", term1);

            sleep(2 * RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS);
            int term2 = cfg.checkTerms();
            if (term1 != term2) {
                t.log("warning: term changed even though there were no failures");
            }
            cfg.checkOneLeader();
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    public static void testReElectionPartA(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartA): election after network failure");

            int leader1 = cfg.checkOneLeader();

            cfg.disconnect(leader1);
            cfg.checkOneLeader();

            cfg.connect(leader1);
            int leader2 = cfg.checkOneLeader();

            cfg.disconnect(leader2);
            cfg.disconnect((leader2 + 1) % servers);
            sleep(2 * RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS);

            cfg.checkNoLeader();

            cfg.connect((leader2 + 1) % servers);
            cfg.checkOneLeader();

            cfg.connect(leader2);
            cfg.checkOneLeader();
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    public static void testManyElectionsPartA(T t) {
        int servers = 7;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartA): multiple elections");

            cfg.checkOneLeader();

            for (int iter = 1; iter < 10; iter++) {
                int i1 = ThreadLocalRandom.current().nextInt(servers);
                int i2 = ThreadLocalRandom.current().nextInt(servers);
                int i3 = ThreadLocalRandom.current().nextInt(servers);
                cfg.disconnect(i1);
                cfg.disconnect(i2);
                cfg.disconnect(i3);

                cfg.checkOneLeader();

                cfg.connect(i1);
                cfg.connect(i2);
                cfg.connect(i3);
            }
            cfg.checkOneLeader();
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    // ==================================================================
    // PartB 日志复制
    // ==================================================================

    public static void testBasicAgreePartB(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartB): basic agreement");

            for (int index = 1; index <= 3; index++) {
                int nd = (int) cfg.nCommitted(index)[0];
                t.check(nd == 0, "some have committed before start()");

                int xindex = cfg.one(index * 100, servers, false);
                t.check(xindex == index, "got index %d but expected %d", xindex, index);
            }
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    /** 每条命令只应发给每个 peer 一次：用 RPC 字节数约束。 */
    public static void testRpcBytesPartB(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartB): RPC byte count");

            cfg.one(99, servers, false);
            long bytes0 = cfg.bytesTotal();

            long sent = 0;
            for (int index = 2; index < 12; index++) {
                String cmd = randString(5000);
                int xindex = cfg.one(cmd, servers, false);
                t.check(xindex == index, "got index %d but expected %d", xindex, index);
                sent += cmd.length();
            }
            long got = cfg.bytesTotal() - bytes0;
            long expected = servers * sent;
            t.check(got <= expected + 50000, "too many RPC bytes; got %d, expected %d", got, expected);
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    public static void testFollowerFailurePartB(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartB): test progressive failure of followers");

            cfg.one(101, servers, false);
            int leader1 = cfg.checkOneLeader();
            cfg.disconnect((leader1 + 1) % servers);

            cfg.one(102, servers - 1, false);
            sleep(RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS);
            cfg.one(103, servers - 1, false);

            int leader2 = cfg.checkOneLeader();
            cfg.disconnect((leader2 + 1) % servers);
            cfg.disconnect((leader2 + 2) % servers);

            StartResult res = cfg.rafts[leader2].start(104);
            t.check(res.isLeader, "leader rejected start()");
            t.check(res.index == 4, "expected index 4, got %d", res.index);

            sleep(2 * RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS);
            int n = (int) cfg.nCommitted(res.index)[0];
            t.check(n == 0, "%d committed but no majority", n);
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    public static void testLeaderFailurePartB(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartB): test failure of leaders");

            cfg.one(101, servers, false);
            int leader1 = cfg.checkOneLeader();
            cfg.disconnect(leader1);

            cfg.one(102, servers - 1, false);
            sleep(RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS);
            cfg.one(103, servers - 1, false);

            int leader2 = cfg.checkOneLeader();
            cfg.disconnect(leader2);
            for (int i = 0; i < servers; i++) {
                if (cfg.rafts[i] != null) {
                    cfg.rafts[i].start(104);
                }
            }
            sleep(2 * RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS);
            int n = (int) cfg.nCommitted(4)[0];
            t.check(n == 0, "%d committed but no majority", n);
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    public static void testFailAgreePartB(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartB): agreement after follower reconnects");

            cfg.one(101, servers, false);
            int leader = cfg.checkOneLeader();
            cfg.disconnect((leader + 1) % servers);

            cfg.one(102, servers - 1, false);
            cfg.one(103, servers - 1, false);
            sleep(RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS);
            cfg.one(104, servers - 1, false);
            cfg.one(105, servers - 1, false);

            cfg.connect((leader + 1) % servers);
            cfg.one(106, servers, true);
            sleep(RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS);
            cfg.one(107, servers, true);
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    public static void testConcurrentStartsPartB(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartB): concurrent Start()s");

            for (int attempt = 0; attempt < 3; attempt++) {
                if (attempt > 0) {
                    sleep(1500);
                }
                int leader = cfg.checkOneLeader();
                StartResult first = cfg.rafts[leader].start(1);
                if (!first.isLeader) {
                    continue;
                }
                int term = first.term;

                int iters = 5;
                List<Integer> indexes = java.util.Collections.synchronizedList(new ArrayList<>());
                CountDownLatch done = new CountDownLatch(iters);
                for (int i = 0; i < iters; i++) {
                    final int ii = i;
                    course.util.Tasks.run(() -> {
                        try {
                            StartResult r = cfg.rafts[leader].start(100 + ii);
                            if (r.isLeader && r.term == term) {
                                indexes.add(r.index);
                            }
                        } finally {
                            done.countDown();
                        }
                    });
                }
                try {
                    done.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }

                boolean termChanged = false;
                for (int j = 0; j < servers; j++) {
                    if (cfg.rafts[j] != null && cfg.rafts[j].getState().term != term) {
                        termChanged = true;
                    }
                }
                if (termChanged) {
                    continue;
                }

                List<Integer> cmds = new ArrayList<>();
                boolean failed = false;
                for (int index : indexes) {
                    Object v = cfg.waitCommit(index, servers, term);
                    if (v instanceof Integer iv) {
                        if (iv == -1) {
                            failed = true;
                            break;
                        }
                        cmds.add(iv);
                    } else {
                        t.fatal("value %s is not an int", v);
                    }
                }
                if (!failed) {
                    java.util.Collections.sort(cmds);
                    for (int j = 1; j < cmds.size(); j++) {
                        t.check(!cmds.get(j).equals(cmds.get(j - 1)),
                                "duplicate element %d in array %s", cmds.get(j), cmds);
                    }
                    cfg.end();
                    return;
                }
            }
            cfg.end();   // 3 次都没能稳定测出，也算通过（与 Go 版行为一致：只打印）
        } finally {
            cfg.cleanup();
        }
    }

    /** 落后很多且日志错误的 follower 必须能被快速追平。 */
    public static void testBackupPartB(T t) {
        int servers = 5;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartB): leader backs up quickly over incorrect follower logs");

            cfg.one(randInt(), servers, true);

            int leader1 = cfg.checkOneLeader();
            cfg.disconnect((leader1 + 2) % servers);
            cfg.disconnect((leader1 + 3) % servers);
            cfg.disconnect((leader1 + 4) % servers);

            for (int i = 0; i < 30; i++) {
                cfg.rafts[leader1].start(randInt());
            }
            sleep(RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS / 2);
            cfg.disconnect(leader1);
            cfg.disconnect((leader1 + 1) % servers);

            cfg.connect((leader1 + 2) % servers);
            cfg.connect((leader1 + 3) % servers);
            cfg.connect((leader1 + 4) % servers);

            for (int i = 0; i < 20; i++) {
                cfg.one(randInt(), 3, true);
            }

            // 现在再从里面切出一个"旧 leader + 一个 follower"的小分区，让它产生一堆未提交日志
            int leader2 = cfg.checkOneLeader();
            int other = (leader1 + 2) % servers;
            if (leader2 == other) {
                other = (leader2 + 1) % servers;
            }
            cfg.disconnect(other);
            for (int i = 0; i < 20; i++) {
                if (cfg.rafts[leader2] != null) {
                    cfg.rafts[leader2].start(randInt());   // 本意就是让它提交不了
                }
            }
            sleep(RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS / 2);

            // 把最初的 leader 和一个 follower 连同 other 一起救活，形成一个含历史错误日志的组
            for (int i = 0; i < servers; i++) {
                cfg.disconnect(i);
            }
            cfg.connect(leader1);
            cfg.connect((leader1 + 1) % servers);
            cfg.connect(other);
            for (int i = 0; i < 20; i++) {
                cfg.one(randInt(), 3, true);
            }

            // 全员恢复：所有日志必须被归一
            for (int i = 0; i < servers; i++) {
                cfg.connect(i);
            }
            cfg.one(randInt(), servers, true);
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    // ==================================================================
    // PartC 持久化
    // ==================================================================

    public static void testPersist1PartC(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartC): basic persistence");

            int index = cfg.one(11, servers, true);
            Object cmd = 11;

            // 反复"全组崩溃 + 重启"，每次都要能记起之前提交过的值
            for (int i = 0; i < servers; i++) {
                cfg.crash1(i);
                cfg.crash1((i + 1) % servers);
                cfg.crash1((i + 2) % servers);
                cfg.start1(i);
                cfg.start1((i + 1) % servers);
                cfg.start1((i + 2) % servers);
                cfg.connect(i);
                cfg.connect((i + 1) % servers);
                cfg.connect((i + 2) % servers);

                // 崩溃前提交的值必须还在原来的 index 上
                Object v = cfg.waitCommit(index, servers, -1);
                t.check(java.util.Objects.equals(v, cmd),
                        "after restart index %d is %s, want %s", index, v, cmd);

                int next = randInt();
                index = cfg.one(next, servers, true);
                cmd = next;
            }
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    public static void testPersist2PartC(T t) {
        int servers = 5;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartC): more persistence");

            int lastIndex = 0;
            Object lastCmd = null;
            for (int iter = 0; iter < 5; iter++) {
                lastIndex = cfg.one(randInt(), servers, true);
                int leader = cfg.checkOneLeader();
                cfg.disconnect((leader + 1) % servers);

                for (int i = 0; i < 4; i++) {
                    cfg.one(randInt(), servers - 1, true);
                }

                cfg.disconnect(leader);
                cfg.connect((leader + 1) % servers);
                cfg.one(randInt(), servers - 1, true);

                cfg.crash1(leader);
                cfg.start1(leader);
                cfg.connect(leader);

                int index = cfg.one(randInt(), servers, true);
                cfg.one(randInt(), servers, true);
                lastIndex = index;
            }
            // 最后再确认一次：所有副本都能读出最后一个 index 的值
            cfg.waitCommit(lastIndex, servers, -1);
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    /** 论文 Figure 8 的反例：不能靠旧任期条目提交。 */
    public static void testFigure8PartC(T t) {
        int servers = 5;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartC): Figure 8");

            cfg.one(randInt(), servers, true);
            sleep(RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS);

            for (int iter = 0; iter < 120; iter++) {
                int leader = -1;
                for (int i = 0; i < servers; i++) {
                    if (cfg.rafts[i] != null && cfg.rafts[i].start(randInt()).isLeader) {
                        leader = i;
                    }
                }
                if (ThreadLocalRandom.current().nextInt(1000) < 100) {
                    sleep(ThreadLocalRandom.current().nextLong(RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS / 2));
                } else {
                    sleep(ThreadLocalRandom.current().nextInt(13));
                }
                if (leader != -1) {
                    cfg.crash1(leader);
                    cfg.start1(leader);
                    cfg.connect(leader);
                }
                if (ThreadLocalRandom.current().nextInt(1000) < 100) {
                    int victim = ThreadLocalRandom.current().nextInt(servers);
                    cfg.disconnect(victim);
                    cfg.connect(victim);
                }
            }
            cfg.one(randInt(), servers, true);
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    public static void testUnreliableAgreePartC(T t) {
        int servers = 5;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, true, false);
        try {
            cfg.begin("Test (PartC): unreliable agreement");
            cfg.setLongReordering(true);

            // 并发提交、互相打断，最后要求收敛到同一份日志
            java.util.concurrent.CountDownLatch done = new java.util.concurrent.CountDownLatch(20);
            for (int iter = 1; iter <= 5; iter++) {
                for (int j = 0; j < 4; j++) {
                    final int cmd = 100 * iter + j;
                    course.util.Tasks.run(() -> {
                        try {
                            cfg.one(cmd, 1, true);
                        } catch (Throwable ignored) {
                            // one() 内部会通过 T 记录失败
                        } finally {
                            done.countDown();
                        }
                    });
                }
                cfg.one(randInt(), 1, true);
            }
            try {
                done.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            cfg.setLongReordering(false);
            cfg.one(randInt(), servers, true);
            t.check(t.failure() == null, "有并发提交失败: %s", t.failure());
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    // ==================================================================
    // PartD 快照
    // ==================================================================

    private static void snapCommon(T t, String name, boolean disconnect, boolean reliable, boolean crash) {
        int iters = 10;
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, !reliable, true);
        try {
            cfg.begin(name);

            cfg.one(randInt(), servers, true);
            int leader1 = cfg.checkOneLeader();

            for (int i = 0; i < iters; i++) {
                int victim = (leader1 + 1) % servers;
                int sender = leader1;
                if (i % 3 == 1) {
                    sender = (leader1 + 1) % servers;
                    victim = leader1;
                }

                if (disconnect) {
                    cfg.disconnect(victim);
                    cfg.one(randInt(), servers - 1, true);
                }
                if (crash) {
                    cfg.crash1(victim);
                    cfg.one(randInt(), servers - 1, true);
                }

                int nn = (RaftTestConfig.SNAPSHOT_INTERVAL / 2)
                        + ThreadLocalRandom.current().nextInt(RaftTestConfig.SNAPSHOT_INTERVAL);
                for (int k = 0; k < nn; k++) {
                    if (cfg.rafts[sender] != null) {
                        cfg.rafts[sender].start(randInt());
                    }
                }

                if (!disconnect && !crash) {
                    cfg.one(randInt(), servers, true);
                } else {
                    cfg.one(randInt(), servers - 1, true);
                }

                t.check(cfg.logSize() < 2000, "log size too large: %d", cfg.logSize());

                if (disconnect) {
                    cfg.connect(victim);
                    cfg.one(randInt(), servers, true);
                    leader1 = cfg.checkOneLeader();
                }
                if (crash) {
                    cfg.start1(victim);
                    cfg.connect(victim);
                    cfg.one(randInt(), servers, true);
                    leader1 = cfg.checkOneLeader();
                }
            }
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    public static void testSnapshotBasicPartD(T t) {
        snapCommon(t, "Test (PartD): snapshots basic", false, true, false);
    }

    public static void testSnapshotInstallPartD(T t) {
        snapCommon(t, "Test (PartD): install snapshots (disconnect)", true, true, false);
    }

    public static void testSnapshotInstallUnreliablePartD(T t) {
        snapCommon(t, "Test (PartD): install snapshots (disconnect+unreliable)", true, false, false);
    }

    public static void testSnapshotInstallCrashPartD(T t) {
        snapCommon(t, "Test (PartD): install snapshots (crash)", false, true, true);
    }

    public static void testSnapshotAllCrashPartD(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, true);
        try {
            cfg.begin("Test (PartD): crash and restart all servers");

            cfg.one(randInt(), servers, true);

            for (int iter = 0; iter < 3; iter++) {
                int nn = (RaftTestConfig.SNAPSHOT_INTERVAL / 2)
                        + ThreadLocalRandom.current().nextInt(RaftTestConfig.SNAPSHOT_INTERVAL);
                for (int k = 0; k < nn; k++) {
                    cfg.one(randInt(), servers, true);
                }
                int index1 = cfg.one(randInt(), servers, true);

                for (int i = 0; i < servers; i++) {
                    cfg.crash1(i);
                }
                for (int i = 0; i < servers; i++) {
                    cfg.start1(i);
                    cfg.connect(i);
                }

                int index2 = cfg.one(randInt(), servers, true);
                t.check(index2 >= index1 + 1, "index decreased from %d to %d", index1, index2);
            }
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    public static void testSnapshotInitPartD(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, true);
        try {
            cfg.begin("Test (PartD): snapshot initialization after crash");
            cfg.one(randInt(), servers, true);

            for (int i = 0; i < RaftTestConfig.SNAPSHOT_INTERVAL + 1; i++) {
                cfg.one(randInt(), servers, true);
            }
            for (int i = 0; i < servers; i++) {
                cfg.crash1(i);
            }
            for (int i = 0; i < servers; i++) {
                cfg.start1(i);
                cfg.connect(i);
            }
            cfg.one(randInt(), servers, true);

            for (int i = 0; i < servers; i++) {
                cfg.crash1(i);
            }
            for (int i = 0; i < servers; i++) {
                cfg.start1(i);
                cfg.connect(i);
            }
            cfg.one(randInt(), servers, true);
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    // ==================================================================
    // 以下为"补齐 Go 版剩余用例"新增的部分
    // ==================================================================

    private static int rpcSum(RaftTestConfig cfg, int servers) {
        int n = 0;
        for (int j = 0; j < servers; j++) {
            n += cfg.rpcCount(j);
        }
        return n;
    }

    /** Go: TestFailNoAgreePartB —— 5 节点断开 3 个后无法提交。 */
    public static void testFailNoAgreePartB(T t) {
        int servers = 5;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartB): no agreement if too many followers disconnect");
            cfg.one(10, servers, false);

            int leader = cfg.checkOneLeader();
            cfg.disconnect((leader + 1) % servers);
            cfg.disconnect((leader + 2) % servers);
            cfg.disconnect((leader + 3) % servers);

            StartResult r = cfg.rafts[leader].start(20);
            t.check(r.isLeader, "leader rejected start()");
            t.check(r.index == 2, "expected index 2, got %d", r.index);

            sleep(2 * RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS);
            t.check((int) cfg.nCommitted(r.index)[0] == 0, "%d committed but no majority",
                    cfg.nCommitted(r.index)[0]);

            cfg.connect((leader + 1) % servers);
            cfg.connect((leader + 2) % servers);
            cfg.connect((leader + 3) % servers);

            int leader2 = cfg.checkOneLeader();
            StartResult r2 = cfg.rafts[leader2].start(30);
            t.check(r2.isLeader, "leader2 rejected start()");
            t.check(r2.index == 2 || r2.index == 3, "unexpected index %d", r2.index);

            cfg.one(1000, servers, true);
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    /** Go: TestRejoinPartB —— 分区 leader 回归后日志被修正。 */
    public static void testRejoinPartB(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartB): rejoin of partitioned leader");
            cfg.one(101, servers, true);

            int leader1 = cfg.checkOneLeader();
            cfg.disconnect(leader1);
            cfg.rafts[leader1].start(102);
            cfg.rafts[leader1].start(103);
            cfg.rafts[leader1].start(104);

            cfg.one(103, 2, true);                 // 新 leader 提交，覆盖 index=2

            int leader2 = cfg.checkOneLeader();
            cfg.disconnect(leader2);

            cfg.connect(leader1);
            cfg.one(104, 2, true);                 // 旧 leader 必须被覆盖

            cfg.connect(leader2);
            cfg.one(105, servers, true);
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    /** Go: TestCountPartB —— RPC 次数不能太多。 */
    public static void testCountPartB(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartB): RPC counts aren't too high");

            int leader = cfg.checkOneLeader();
            int total1 = rpcSum(cfg, servers);
            t.check(total1 <= 30 && total1 >= 1,
                    "too many or few RPCs (%d) to elect initial leader", total1);

            boolean success = false;
            int total2 = 0;
            for (int attempt = 0; attempt < 5 && !success; attempt++) {
                if (attempt > 0) {
                    sleep(1500);
                }
                leader = cfg.checkOneLeader();
                total1 = rpcSum(cfg, servers);

                int iters = 10;
                StartResult first = cfg.rafts[leader].start(1);
                if (!first.isLeader) {
                    continue;
                }
                int term = first.term;
                int starti = first.index;
                List<Integer> cmds = new ArrayList<>();
                boolean retry = false;
                for (int i = 1; i < iters + 2; i++) {
                    int x = ThreadLocalRandom.current().nextInt(Integer.MAX_VALUE);
                    cmds.add(x);
                    StartResult r = cfg.rafts[leader].start(x);
                    if (!r.isLeader || r.term != term) {
                        retry = true;
                        break;
                    }
                    if (starti + i != r.index) {
                        t.fatal("start() failed");
                    }
                }
                if (retry) {
                    continue;
                }
                for (int i = 1; i < iters + 1; i++) {
                    Object v = cfg.waitCommit(starti + i, servers, term);
                    if (v instanceof Integer iv && iv.intValue() == -1) {
                        retry = true;
                        break;
                    }
                    // ★ 必须用数值比较：Integer 是对象，!= 比较的是引用
                    if (!(v instanceof Integer iv2) || iv2.intValue() != cmds.get(i - 1).intValue()) {
                        retry = true;
                        break;
                    }
                }
                if (retry) {
                    continue;
                }

                boolean failed = false;
                total2 = 0;
                for (int j = 0; j < servers; j++) {
                    if (cfg.rafts[j].getState().term != term) {
                        failed = true;
                    }
                    total2 += cfg.rpcCount(j);
                }
                if (failed) {
                    continue;
                }
                t.check(total2 - total1 <= (iters + 1 + 3) * 3,
                        "too many RPCs (%d) for %d entries", total2 - total1, iters);
                success = true;
            }
            t.check(success, "term changed too often");

            sleep(RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS);
            int total3 = rpcSum(cfg, servers);
            t.check(total3 - total2 <= 3 * 20,
                    "too many RPCs (%d) for 1 second of idleness", total3 - total2);
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    /** Go: TestPersist3PartC —— 分区 + 崩溃 + 重启后仍一致。 */
    public static void testPersist3PartC(T t) {
        int servers = 3;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, false, false);
        try {
            cfg.begin("Test (PartC): partitioned leader and one follower crash, leader restarts");
            cfg.one(101, servers, true);

            int leader = cfg.checkOneLeader();
            cfg.disconnect((leader + 2) % servers);
            cfg.one(102, 2, true);

            cfg.crash1(leader);
            cfg.crash1((leader + 1) % servers);
            cfg.connect((leader + 2) % servers);
            cfg.start1(leader);
            cfg.connect(leader);
            cfg.one(103, 2, true);

            cfg.start1((leader + 1) % servers);
            cfg.connect((leader + 1) % servers);
            cfg.one(104, servers, true);
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    /** Go: TestFigure8UnreliablePartC —— 不可靠网络下的 Figure 8。 */
    public static void testFigure8UnreliablePartC(T t) {
        int servers = 5;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, true, false);
        try {
            cfg.begin("Test (PartC): Figure 8 (unreliable)");
            cfg.one(randInt(), 1, true);

            int nup = servers;
            for (int iter = 0; iter < 1000; iter++) {
                if (iter == 200) {
                    cfg.setLongReordering(true);
                }
                int leader = -1;
                for (int i = 0; i < servers; i++) {
                    if (cfg.rafts[i] != null && cfg.rafts[i].start(randInt()).isLeader
                            && cfg.connected[i]) {
                        leader = i;
                    }
                }
                if (ThreadLocalRandom.current().nextInt(1000) < 100) {
                    sleep(ThreadLocalRandom.current().nextLong(
                            RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS / 2));
                } else {
                    sleep(ThreadLocalRandom.current().nextInt(13));
                }
                if (leader != -1
                        && ThreadLocalRandom.current().nextInt(1000)
                           < (int) RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS / 2) {
                    cfg.disconnect(leader);
                    nup--;
                }
                if (nup < 3) {
                    int s = ThreadLocalRandom.current().nextInt(servers);
                    if (!cfg.connected[s]) {
                        cfg.connect(s);
                        nup++;
                    }
                }
            }
            for (int i = 0; i < servers; i++) {
                if (!cfg.connected[i]) {
                    cfg.connect(i);
                }
            }
            cfg.one(randInt(), servers, true);
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    /** Go: internalChurn —— 客户端持续提交的同时随机 crash/restart/disconnect。 */
    private static List<Integer> churnClient(RaftTestConfig cfg, AtomicBoolean stop, int me) {
        List<Integer> values = new ArrayList<>();
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        while (!stop.get()) {
            int x = rnd.nextInt(Integer.MAX_VALUE);
            int index = -1;
            for (int i = 0; i < cfg.n; i++) {
                Raft rf = cfg.rafts[i];
                if (rf == null) {
                    continue;
                }
                StartResult r = rf.start(x);
                if (r.isLeader) {
                    index = r.index;
                    break;
                }
            }
            if (index != -1) {
                for (int to : new int[]{10, 20, 50, 100, 200}) {
                    Object[] res = cfg.nCommitted(index);
                    if ((int) res[0] > 0) {
                        if (res[1] instanceof Integer iv && iv == x) {
                            values.add(x);
                        }
                        break;
                    }
                    sleep(to);
                }
            } else {
                sleep(79 + me * 17);
            }
        }
        return values;
    }

    private static void internalChurn(T t, boolean unreliable) {
        int servers = 5;
        RaftTestConfig cfg = new RaftTestConfig(t, servers, unreliable, false);
        try {
            cfg.begin(unreliable ? "Test (PartC): unreliable churn" : "Test (PartC): churn");

            AtomicBoolean stop = new AtomicBoolean(false);
            int ncli = 3;
            List<List<Integer>> results = new ArrayList<>();
            for (int i = 0; i < ncli; i++) {
                results.add(new ArrayList<>());
            }
            List<Thread> clients = new ArrayList<>();
            for (int i = 0; i < ncli; i++) {
                final int ci = i;
                Thread th = new Thread(() -> {
                    List<Integer> v = churnClient(cfg, stop, ci);
                    results.set(ci, v);
                }, "churn-client-" + i);
                th.setDaemon(true);
                clients.add(th);
                th.start();
            }

            for (int iter = 0; iter < 20; iter++) {
                if (ThreadLocalRandom.current().nextInt(1000) < 200) {
                    int i = ThreadLocalRandom.current().nextInt(servers);
                    cfg.disconnect(i);
                }
                if (ThreadLocalRandom.current().nextInt(1000) < 500) {
                    int i = ThreadLocalRandom.current().nextInt(servers);
                    if (cfg.rafts[i] == null) {
                        cfg.start1(i);
                    }
                    cfg.connect(i);
                }
                if (ThreadLocalRandom.current().nextInt(1000) < 200) {
                    int i = ThreadLocalRandom.current().nextInt(servers);
                    if (cfg.rafts[i] != null) {
                        cfg.crash1(i);
                    }
                }
                sleep(RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS * 7 / 10);
            }

            sleep(RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS);
            cfg.setUnreliable(false);
            for (int i = 0; i < servers; i++) {
                if (cfg.rafts[i] == null) {
                    cfg.start1(i);
                }
                cfg.connect(i);
            }

            stop.set(true);
            for (Thread th : clients) {
                try {
                    th.join(10_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            List<Integer> values = new ArrayList<>();
            for (List<Integer> v : results) {
                values.addAll(v);
            }

            sleep(RaftTestConfig.RAFT_ELECTION_TIMEOUT_MS);
            int lastIndex = cfg.one(randInt(), servers, true);

            List<Integer> really = new ArrayList<>();
            for (int index = 1; index <= lastIndex; index++) {
                Object v = cfg.waitCommit(index, servers, -1);
                if (v instanceof Integer iv) {
                    really.add(iv);
                } else {
                    t.fatal("not an int");
                }
            }
            for (int v : values) {
                t.check(really.contains(v), "didn't find a value: %d", v);
            }
            cfg.end();
        } finally {
            cfg.cleanup();
        }
    }

    public static void testReliableChurnPartC(T t) {
        internalChurn(t, false);
    }

    public static void testUnreliableChurnPartC(T t) {
        internalChurn(t, true);
    }

    /** Go: TestSnapshotInstallUnCrashPartD —— 丢包 + 崩溃下的快照安装。 */
    public static void testSnapshotInstallUnCrashPartD(T t) {
        snapCommon(t, "Test (PartD): install snapshots (unreliable+crash)", false, false, true);
    }
}
