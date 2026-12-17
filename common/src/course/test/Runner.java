package course.test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * 测试运行器，对应 Go 的 {@code go test -run PartA} 与 tools/dstest。
 *
 * <pre>
 *   ./run-tests.sh solution raft PartA            # 跑 PartA 全部用例
 *   ./run-tests.sh solution raft PartA -n 5 -p 4  # 每个用例重复 5 次，4 并发
 *   ./run-tests.sh solution raft all -v          # 全部 + 打印失败栈
 * </pre>
 *
 * <p>约定：测试类里所有 {@code public static void testXxx(T t)} 都是用例，
 * 名字里包含 group 关键字（大小写不敏感）即被选中。
 */
public final class Runner {

    private static final Map<String, String> SUITES = Map.of(
            "raft", "course.raft.RaftTests",
            "kvraft", "course.kvraft.KvraftTests",
            "shardctrler", "course.shardctrler.ShardCtrlerTests",
            "shardkv", "course.shardkv.ShardKvTests");

    private Runner() {
    }

    public static void main(String[] args) {
        String suite = args.length > 0 ? args[0] : "raft";
        String group = args.length > 1 ? args[1] : "all";
        int iterations = 1;
        int parallelism = 1;
        boolean verboseFlag = false;
        int timeoutSecFlag = 300;
        for (int i = 2; i < args.length; i++) {
            switch (args[i]) {
                case "-n" -> iterations = Integer.parseInt(args[++i]);
                case "-p" -> parallelism = Integer.parseInt(args[++i]);
                case "-v" -> verboseFlag = true;
                case "-t" -> timeoutSecFlag = Integer.parseInt(args[++i]);
                default -> {
                    System.out.println("未知参数: " + args[i]);
                    System.exit(2);
                }
            }
        }

        String cls = SUITES.get(suite.toLowerCase(Locale.ROOT));
        if (cls == null) {
            System.out.println("未知 suite: " + suite + "（可选 raft/kvraft/shardctrler/shardkv）");
            System.exit(2);
        }

        List<Method> tests = new ArrayList<>();
        try {
            Class<?> c = Class.forName(cls);
            for (Method m : c.getMethods()) {
                if (m.getName().startsWith("test")
                        && Modifier.isStatic(m.getModifiers())
                        && m.getParameterCount() == 1
                        && m.getParameterTypes()[0] == T.class) {
                    if (group.equalsIgnoreCase("all")
                            || m.getName().toLowerCase(Locale.ROOT).contains(group.toLowerCase(Locale.ROOT))) {
                        tests.add(m);
                    }
                }
            }
        } catch (ClassNotFoundException e) {
            System.out.println("找不到测试类 " + cls + "（是不是没编译 tests/ ？）");
            System.exit(2);
        }
        tests.sort(Comparator.comparing(Method::getName));
        if (tests.isEmpty()) {
            System.out.println("没有匹配 group=" + group + " 的用例");
            System.exit(2);
        }

        System.out.printf(Locale.ROOT, "==> %s / %s : %d 个用例 × %d 次，并发 %d%n",
                suite, group, tests.size(), iterations, parallelism);

        final boolean verbose = verboseFlag;
        final int timeoutSec = timeoutSecFlag;
        ExecutorService pool = Executors.newFixedThreadPool(Math.max(1, parallelism));
        List<Future<String>> futures = new ArrayList<>();
        for (Method m : tests) {
            for (int it = 0; it < iterations; it++) {
                final int iteration = it;
                futures.add(pool.submit((Callable<String>) () -> runOne(m, iteration, verbose, timeoutSec)));
            }
        }

        int failed = 0;
        for (Future<String> f : futures) {
            try {
                String res = f.get(timeoutSec + 120L, TimeUnit.SECONDS);
                if (res != null) {
                    System.out.println(res);
                    failed++;
                }
            } catch (Exception e) {
                System.out.println("  ?? 用例执行异常: " + e);
                failed++;
            }
        }
        pool.shutdownNow();

        System.out.println();
        if (failed == 0) {
            System.out.println("PASS  全部 " + futures.size() + " 次运行通过");
        } else {
            System.out.println("FAIL  " + failed + " / " + futures.size() + " 次运行失败");
            System.exit(1);
        }
    }

    /** 返回 null 表示通过，否则返回失败描述。 */
    private static String runOne(Method m, int iteration, boolean verbose, int timeoutSec) {
        String label = pretty(m.getName()) + (iteration > 0 ? " #" + (iteration + 1) : "");
        T t = new T(m.getName());
        long begin = System.nanoTime();
        try {
            m.invoke(null, t);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            double sec = (System.nanoTime() - begin) / 1e9;
            String msg = cause instanceof AssertionError && cause.getMessage() != null
                    ? cause.getMessage() : String.valueOf(cause);
            System.out.printf(Locale.ROOT, "  FAIL  %-42s %6.1fs  %s%n", label, sec, abbreviate(msg));
            if (verbose) {
                cause.printStackTrace(System.out);
            }
            return label;
        } catch (Throwable e) {
            return label;
        }
        double sec = (System.nanoTime() - begin) / 1e9;
        System.out.printf(Locale.ROOT, "  ok    %-42s %6.1fs%n", label, sec);
        return null;
    }

    private static String abbreviate(String s) {
        s = s.replace('\n', ' ');
        return s.length() > 200 ? s.substring(0, 200) + "..." : s;
    }

    /** initialElectionPartA -> "initial election (PartA)"，与 Go 的输出风格接近。 */
    private static String pretty(String methodName) {
        String n = methodName.startsWith("test") ? methodName.substring(4) : methodName;
        String part = "";
        int i = n.lastIndexOf("Part");
        if (i > 0) {
            part = " (" + n.substring(i) + ")";
            n = n.substring(0, i);
        }
        String spaced = n.replaceAll("([a-z0-9])([A-Z])", "$1 $2").toLowerCase(Locale.ROOT);
        return spaced + part;
    }
}