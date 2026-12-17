package course.labrpc;

/**
 * 对应 Go 版 labrpc 的 ClientEnd：一个客户端端点，连到某个 server 名字上。
 *
 * <pre>
 *   boolean ok = end.call("Raft.AppendEntries", args, reply);
 * </pre>
 *
 * <p>返回 false 表示请求或回复被网络丢弃、或对端已停止服务；
 * 返回 true 时 {@code reply} 已被填好。同一个 end 上并发调用是允许的，
 * **回复可能乱序到达**（这正是 Raft 必须处理乱序的原因）。
 */
public class ClientEnd {

    private final Network net;
    private final String endName;

    ClientEnd(Network net, String endName) {
        this.net = net;
        this.endName = endName;
    }

    public String endName() {
        return endName;
    }

    public boolean call(String svcMeth, Object args, Object reply) {
        return net.call(this, svcMeth, args, reply);
    }
}
