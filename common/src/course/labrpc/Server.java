package course.labrpc;

import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 对应 Go 版 labrpc 的 Server：一个 RPC 端点，可以挂多个 service。
 *
 * <p>像 Go 一样按名字派发：{@code "Raft.AppendEntries"} 会被拆成
 * service="Raft"、method="AppendEntries"，在注册的服务对象上找
 * 签名为 {@code (Args, Reply)} 的方法并调用。
 */
public class Server {

    private final Network net;
    private final Map<String, Object> services = new HashMap<>();
    private final Map<String, Method> methodCache = new HashMap<>();
    private final AtomicInteger count = new AtomicInteger();
    private long bytes;

    Server(Network net) {
        this.net = net;
    }

    public void addService(String name, Object impl) {
        synchronized (services) {
            services.put(name, impl);
        }
    }

    public int getCount() {
        return count.get();
    }

    void addBytes(long n) {
        synchronized (services) {
            bytes += n;
        }
    }

    Object dispatch(String svcMeth, Object args) {
        count.incrementAndGet();
        int dot = svcMeth.lastIndexOf('.');
        if (dot < 0) {
            throw new RpcException("svcMeth 必须形如 \"Raft.RequestVote\"，收到: " + svcMeth);
        }
        String serviceName = svcMeth.substring(0, dot);
        String methodName = svcMeth.substring(dot + 1);

        Object svc;
        synchronized (services) {
            svc = services.get(serviceName);
        }
        if (svc == null) {
            throw new RpcException("没有注册名为 " + serviceName + " 的 service");
        }
        try {
            Method m = findMethod(svcMeth, svc.getClass(), methodName);
            Object reply = m.getParameterTypes()[1].getDeclaredConstructor().newInstance();
            m.invoke(svc, args, reply);
            return reply;
        } catch (RpcException e) {
            throw e;
        } catch (Throwable e) {
            // Go 里 handler panic 会打崩进程；这里转成 RPC 失败（返回 false）。
            // 注意：测试会频繁 kill 服务，少数"正在处理中被杀"的异常属于正常现象，
            // 所以默认只打一行；需要完整栈时用 VERBOSE=0。
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            System.err.println("[labrpc] handler " + svcMeth + " 抛异常: " + cause);
            if (course.util.Log.debugEnabled()) {
                cause.printStackTrace(System.err);
            }
            throw new RpcException("handler 抛异常: " + cause, cause);
        }
    }

    private Method findMethod(String key, Class<?> cls, String methodName) {
        synchronized (methodCache) {
            Method cached = methodCache.get(key);
            if (cached != null) {
                return cached;
            }
            for (Method m : cls.getMethods()) {
                if (m.getName().equals(methodName) && m.getParameterCount() == 2) {
                    methodCache.put(key, m);
                    return m;
                }
            }
            throw new RpcException("service 上没有找到方法 " + methodName + "(Args, Reply)");
        }
    }
}
