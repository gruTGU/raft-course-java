package course.labrpc;

import course.labgob.LabGob;
import course.util.Log;
import course.util.Tasks;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 对应 Go 版 labrpc 的 Network：一个可以丢包、延迟、乱序、断连的模拟网络。
 *
 * <p>与 Go 版语义保持一致：
 * <ul>
 *   <li>{@code setReliable(false)}：请求与回复各 10% 丢失，且请求先随机延迟 0~26ms；</li>
 *   <li>{@code setLongReordering(true)}：60% 的回复延迟 200~2200ms（制造乱序）；</li>
 *   <li>{@code setLongDelays(true)}：断连时的失败回复最多延迟 7s（检验调用方是否同步阻塞）；</li>
 *   <li>参数与回复都经过一次编解码，"过网线"后不共享对象引用。</li>
 * </ul>
 *
 * <p><b>Java 版实现要点</b>：Go 用一个 goroutine 派发，Java 用
 * 单线程 {@code endCh} + 线程池执行 handler，行为等价且避免线程爆炸。
 */
public class Network {

    /** 一次 RPC 请求。 */
    private static final class Req {
        final String endName;
        final String svcMeth;   // 形如 "Raft.AppendEntries"
        final byte[] args;
        final int argsBytes;
        final BlockingQueue<Object[]> replyCh = new ArrayBlockingQueue<>(1);

        Req(String endName, String svcMeth, byte[] args) {
            this.endName = endName;
            this.svcMeth = svcMeth;
            this.args = args;
            this.argsBytes = args.length;
        }
    }

    private final Object lock = new Object();
    private boolean reliable = true;
    private boolean longDelays = false;
    private boolean longReordering = false;

    private final Map<String, ClientEnd> ends = new HashMap<>();
    private final Map<String, Boolean> enabled = new HashMap<>();
    private final Map<String, Server> servers = new HashMap<>();
    private final Map<String, String> connections = new HashMap<>();

    private final AtomicInteger count = new AtomicInteger();
    private final AtomicLong bytes = new AtomicLong();

    private final BlockingQueue<Req> endCh = new ArrayBlockingQueue<>(1 << 16);
    private volatile boolean done = false;

    private final ExecutorService workers = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "labrpc-worker");
        t.setDaemon(true);
        return t;
    });
    private final ScheduledExecutorService timer = Executors.newScheduledThreadPool(2, r -> {
        Thread t = new Thread(r, "labrpc-timer");
        t.setDaemon(true);
        return t;
    });
    private final Thread dispatcher;

    public Network() {
        dispatcher = Tasks.spawnLoop("labrpc-dispatch", () -> {
            while (!done) {
                Req req;
                try {
                    req = endCh.poll(50, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    return;
                }
                if (req == null) {
                    continue;
                }
                final Req r = req;
                try {
                    workers.execute(() -> processReq(r));
                } catch (java.util.concurrent.RejectedExecutionException e) {
                    replyNow(r, false);      // Network 已 cleanup：按失败返回
                }
            }
        });
    }

    // ------------------------------------------------------------------
    // 拓扑管理
    // ------------------------------------------------------------------

    public ClientEnd makeEnd(String endName) {
        synchronized (lock) {
            if (ends.containsKey(endName)) {
                throw new RpcException("makeEnd: " + endName + " 已经存在");
            }
            ClientEnd e = new ClientEnd(this, endName);
            ends.put(endName, e);
            enabled.put(endName, false);
            connections.put(endName, null);
            return e;
        }
    }

    public Server makeServer() {
        return new Server(this);
    }

    public void addServer(String serverName, Server s) {
        synchronized (lock) {
            servers.put(serverName, s);
        }
    }

    public void deleteServer(String serverName) {
        synchronized (lock) {
            servers.put(serverName, null);
        }
    }

    /** 一个 ClientEnd 一辈子只能 connect 一次。 */
    public void connect(String endName, String serverName) {
        synchronized (lock) {
            connections.put(endName, serverName);
        }
    }

    public void enable(String endName, boolean en) {
        synchronized (lock) {
            enabled.put(endName, en);
        }
    }

    /**
     * 把"指向某个 server 的所有 end"一起启用/禁用。
     * 上层（kvraft/shardkv 的测试）用它模拟"某个副本下线"，比逐个 end 开关不易出错。
     */
    public void enableServer(String serverName, boolean en) {
        synchronized (lock) {
            for (Map.Entry<String, String> e : connections.entrySet()) {
                if (serverName.equals(e.getValue())) {
                    enabled.put(e.getKey(), en);
                }
            }
        }
    }

    public void setReliable(boolean yes) {
        synchronized (lock) {
            reliable = yes;
        }
    }

    public void setLongReordering(boolean yes) {
        synchronized (lock) {
            longReordering = yes;
        }
    }

    public void setLongDelays(boolean yes) {
        synchronized (lock) {
            longDelays = yes;
        }
    }

    /** 调试用：当前被启用的 end 数量。 */
    public int enabledCount() {
        synchronized (lock) {
            int c = 0;
            for (boolean b : enabled.values()) {
                if (b) {
                    c++;
                }
            }
            return c;
        }
    }

    public int getTotalCount() {
        return count.get();
    }

    public long getTotalBytes() {
        return bytes.get();
    }

    public int getCount(String serverName) {
        synchronized (lock) {
            Server s = servers.get(serverName);
            return s == null ? 0 : s.getCount();
        }
    }

    public void cleanup() {
        done = true;
        dispatcher.interrupt();
        timer.shutdownNow();
        workers.shutdownNow();
    }

    // ------------------------------------------------------------------
    // RPC
    // ------------------------------------------------------------------

    boolean call(ClientEnd end, String svcMeth, Object args, Object reply) {
        if (reply == null) {
            throw new RpcException("Call 的 reply 不能为 null（需要传对象以便回填）");
        }
        byte[] payload;
        try {
            payload = LabGob.encode(args);
        } catch (RuntimeException e) {
            throw new RpcException("Call(\"" + svcMeth + "\") 编码参数失败: " + e.getMessage(), e);
        }
        Req req = new Req(end.endName(), svcMeth, payload);
        count.incrementAndGet();
        if (done) {
            return false;
        }
        try {
            endCh.put(req);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }

        Object[] rep;
        try {
            // Go 版会一直等到网络给出结果；这里给一个宽松的上限，避免测试因 bug 永久挂住。
            rep = req.replyCh.poll(60, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
        if (rep == null || !((Boolean) rep[0])) {
            return false;
        }
        Copy.fieldsInto(rep[1], reply);
        return true;
    }

    private void processReq(Req req) {
        boolean enabledNow;
        String serverName;
        Server server;
        boolean rel;
        boolean reorder;
        synchronized (lock) {
            enabledNow = Boolean.TRUE.equals(enabled.get(req.endName));
            serverName = connections.get(req.endName);
            server = serverName == null ? null : servers.get(serverName);
            rel = reliable;
            reorder = longReordering;
        }

        if (!enabledNow || serverName == null || server == null) {
            failLater(req, 0);
            return;
        }

        if (!rel) {
            sleep(ThreadLocalRandom.current().nextInt(27));
            if (ThreadLocalRandom.current().nextInt(1000) < 100) {
                replyNow(req, false);       // 请求丢了，等价于超时
                return;
            }
        }

        // 在池子里执行 handler，同时轮询"服务器是否被杀掉"
        FutureTask<Object> task = new FutureTask<>(() -> dispatch(server, req));
        try {
            workers.execute(task);
        } catch (java.util.concurrent.RejectedExecutionException e) {
            replyNow(req, false);
            return;
        }

        Object replyObj = null;
        boolean ok = false;
        while (true) {
            try {
                replyObj = task.get(100, TimeUnit.MILLISECONDS);
                ok = true;
                break;
            } catch (java.util.concurrent.TimeoutException te) {
                if (isServerDead(req.endName, serverName, server)) {
                    task.cancel(true);
                    break;
                }
            } catch (Exception e) {
                break; // handler 抛异常：按失败处理
            }
        }

        if (!ok || isServerDead(req.endName, serverName, server)) {
            replyNow(req, false);
            return;
        }

        byte[] repBytes;
        try {
            repBytes = LabGob.encode(replyObj);
        } catch (RuntimeException e) {
            Log.println("[labrpc] %s 回复编码失败: %s", req.svcMeth, e.getMessage());
            replyNow(req, false);
            return;
        }
        bytes.addAndGet(repBytes.length);

        if (!rel && ThreadLocalRandom.current().nextInt(1000) < 100) {
            replyNow(req, false);           // 回复丢了
            return;
        }
        if (reorder && ThreadLocalRandom.current().nextInt(900) < 600) {
            int ms = 200 + ThreadLocalRandom.current().nextInt(1 + ThreadLocalRandom.current().nextInt(2000));
            timer.schedule(() -> deliver(req, repBytes), ms, TimeUnit.MILLISECONDS);
            return;
        }
        deliver(req, repBytes);
    }

    private Object dispatch(Server server, Req req) {
        // 参数"过网线"：解码出一份全新的对象
        Object args = LabGob.decode(req.args);
        server.addBytes(req.argsBytes);
        return server.dispatch(req.svcMeth, args);
    }

    private void deliver(Req req, byte[] repBytes) {
        Object reply = LabGob.decode(repBytes);
        req.replyCh.offer(new Object[]{Boolean.TRUE, reply});
    }

    private void replyNow(Req req, boolean ok) {
        req.replyCh.offer(new Object[]{ok, null});
    }

    private void failLater(Req req, int ms) {
        int delay = ms;
        if (longDelays) {
            delay = ThreadLocalRandom.current().nextInt(7000);
        } else if (delay <= 0) {
            delay = ThreadLocalRandom.current().nextInt(100);
        }
        if (delay <= 0) {
            replyNow(req, false);
        } else {
            timer.schedule(() -> replyNow(req, false), delay, TimeUnit.MILLISECONDS);
        }
    }

    private boolean isServerDead(String endName, String serverName, Server server) {
        synchronized (lock) {
            return !Boolean.TRUE.equals(enabled.get(endName)) || servers.get(serverName) != server;
        }
    }

    private static void sleep(int ms) {
        if (ms <= 0) {
            return;
        }
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** 供测试框架使用：把断开/恢复封装成一对方法。 */
    public List<ClientEnd> allEnds() {
        synchronized (lock) {
            return new ArrayList<>(ends.values());
        }
    }
}