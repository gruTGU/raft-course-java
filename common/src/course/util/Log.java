package course.util;

import java.util.Locale;

/**
 * 分级日志，对应 Go 版 raft/util.go 的 LOG()。
 *
 * <p>输出格式：{@code 000123 T0004 VOTE S1 <- S2, Vote granted}
 * <pre>
 *   000123  距进程启动的毫秒数/100
 *   T0004   当前 term
 *   VOTE    topic
 *   S1      本节点 id
 * </pre>
 *
 * <p>用环境变量 VERBOSE 控制：不设置时**什么都不打印**（与 Go 版一致），
 * VERBOSE=0 打印 ERRO 以上，VERBOSE=3 全开。
 *
 * <pre>
 *   VERBOSE=3 ./run-tests.sh solution raft PartA | ./tools/dslogs --just VOTE,LEAD
 * </pre>
 */
public final class Log {

    // 层级
    public static final String ERRO = "ERRO"; // 3
    public static final String WARN = "WARN"; // 2
    public static final String INFO = "INFO"; // 1
    public static final String DBUG = "DBUG"; // 0

    // INFO 级别的细分 topic（与 Go 版一一对应）
    public static final String CLNT = "CLNT";
    public static final String CMIT = "CMIT";
    public static final String DROP = "DROP";
    public static final String LEAD = "LEAD";
    public static final String LOG1 = "LOG1"; // 发送日志
    public static final String LOG2 = "LOG2"; // 接收日志
    public static final String PERS = "PERS";
    public static final String SNAP = "SNAP";
    public static final String TERM = "TERM";
    public static final String TEST = "TEST";
    public static final String TIMR = "TIMR";
    public static final String TRCE = "TRCE";
    public static final String VOTE = "VOTE";
    public static final String APLY = "APLY";

    private static final int LEVEL;
    private static final long START = System.nanoTime();
    /** 只在打印时用于同步，避免多线程输出交错。 */
    private static final Object OUT = new Object();

    static {
        int level = topicLevel(ERRO) + 1; // 默认 4：不打印任何东西
        String v = System.getenv("VERBOSE");
        if (v != null && !v.isBlank()) {
            try {
                level = Integer.parseInt(v.trim());
            } catch (NumberFormatException e) {
                throw new IllegalStateException("Invalid verbosity " + v);
            }
        }
        LEVEL = level;
    }

    private Log() {
    }

    public static int topicLevel(String topic) {
        switch (topic) {
            case ERRO:
                return 3;
            case WARN:
                return 2;
            case INFO:
                return 1;
            case DBUG:
                return 0;
            default:
                return 1;
        }
    }

    public static void log(int peerId, int term, String topic, String fmt, Object... args) {
        if (LEVEL > topicLevel(topic)) {
            return;
        }
        long us = (System.nanoTime() - START) / 100_000;
        String msg = String.format(Locale.ROOT, fmt, args);
        synchronized (OUT) {
            System.out.printf(Locale.ROOT, "%06d T%04d %s S%d %s%n", us, term, topic, peerId, msg);
        }
    }

    /** 不关心 peer/term 的普通输出（测试框架用）。 */
    public static void println(String fmt, Object... args) {
        synchronized (OUT) {
            System.out.printf(Locale.ROOT, fmt + "%n", args);
        }
    }

    public static boolean debugEnabled() {
        return LEVEL <= 0;
    }
}