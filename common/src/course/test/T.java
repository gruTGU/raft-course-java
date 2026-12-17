package course.test;

import java.util.ArrayList;
import java.util.List;

/**
 * 极简测试上下文，对应 Go 的 {@code *testing.T}。
 *
 * <p>只有 4 个能力：{@link #check}、{@link #fatal}、{@link #log}、{@link #sleep}。
 * 用 {@code check} 断言，失败会抛 {@link AssertionError}，由 {@code Runner} 捕获并统计。
 *
 * <p><b>注意</b>：工作线程（例如测试里的 client 线程）里抛出的 AssertionError
 * 不会自动让用例失败，所以测试里由辅助线程完成的工作请调用
 * {@link #checkThreadSafe}，它会记录失败并让主线程最终发现。
 */
public class T {

    public final String name;
    private final long startNanos = System.nanoTime();
    private final List<String> failures = new ArrayList<>();
    private final List<String> logs = new ArrayList<>();

    public T(String name) {
        this.name = name;
    }

    public synchronized void check(boolean cond, String fmt, Object... args) {
        if (!cond) {
            String msg = args.length == 0 ? fmt : String.format(fmt, args);
            failures.add(msg);
            throw new AssertionError(msg);
        }
    }

    /** 线程安全版本：记录失败但不抛（用于工作线程）。 */
    public synchronized void checkThreadSafe(boolean cond, String fmt, Object... args) {
        if (!cond) {
            failures.add(args.length == 0 ? fmt : String.format(fmt, args));
        }
    }

    public void fatal(String fmt, Object... args) {
        String msg = args.length == 0 ? fmt : String.format(fmt, args);
        synchronized (this) {
            failures.add(msg);
        }
        throw new AssertionError(msg);
    }

    public void log(String fmt, Object... args) {
        String msg = args.length == 0 ? fmt : String.format(fmt, args);
        synchronized (this) {
            logs.add(msg);
        }
        System.out.println("  " + msg);
    }

    public void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public synchronized String failure() {
        return failures.isEmpty() ? null : String.join("; ", failures);
    }

    public double elapsedSeconds() {
        return (System.nanoTime() - startNanos) / 1e9;
    }

    public synchronized void flushLogs() {
        if (System.getenv("TEST_LOG") != null) {
            logs.forEach(System.out::println);
        }
    }
}