package course.util;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 一个极简的 "go f()" 替身。
 *
 * <p>Go 里每个 RPC 都用一个 goroutine 发出去，Java 里如果用
 * {@code new Thread(...)} 会在高频心跳下创建几千条线程。这里用**共享的缓存线程池**，
 * 语义上仍等价于 "异步执行、不等待结果"。
 *
 * <p>区别要注意：Go 的 goroutine 可以被 {@code rf.kill()} 通过 channel 感知退出；
 * Java 的线程池任务不会被"杀死"，所以 **长时间循环（ticker）必须用
 * {@link #spawnLoop} 建独立线程并配合 interrupt**，短任务（单次 RPC）才用 {@link #run}。
 */
public final class Tasks {

    private static final AtomicInteger SEQ = new AtomicInteger();

    private static final ThreadFactory FACTORY = r -> {
        Thread t = new Thread(r, "task-" + SEQ.incrementAndGet());
        t.setDaemon(true); // 让 JVM 能退出，避免测试进程挂住
        return t;
    };

    private static final ExecutorService POOL = Executors.newCachedThreadPool(FACTORY);

    private Tasks() {
    }

    /** 等价于 Go 的 {@code go f()}：提交到共享线程池，不等待。 */
    public static void run(Runnable r) {
        POOL.execute(() -> {
            try {
                r.run();
            } catch (Throwable t) {
                // Go 里 goroutine panic 会打崩进程；这里打印出来便于定位，
                // 但不影响其它线程（RPC 的失败由 Call 返回 false 表达）。
                System.err.println("[Tasks] uncaught in task: " + t);
                t.printStackTrace(System.err);
            }
        });
    }

    /** 长生命周期的 ticker 用独立线程，便于 kill 时 interrupt。 */
    public static Thread spawnLoop(String name, Runnable r) {
        Thread t = new Thread(() -> {
            try {
                r.run();
            } catch (Throwable e) {
                if (!(e instanceof InterruptedException)) {
                    System.err.println("[Tasks] uncaught in loop " + name + ": " + e);
                    e.printStackTrace(System.err);
                }
            }
        }, name);
        t.setDaemon(true);
        t.start();
        return t;
    }

    /** 等价于 {@code time.Sleep}，可被 interrupt 提前返回（用 InterruptedException 通知调用方）。 */
    public static void sleep(long ms) throws InterruptedException {
        Thread.sleep(ms);
    }

    /** sleep 的可中断静默版本：被打断时设置 interrupt 标志并返回 false。 */
    public static boolean sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}