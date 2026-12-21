package course.kvraft;

import course.labgob.LabGob;
import course.labrpc.ClientEnd;

import static course.kvraft.KvCommon.*;

/**
 * kvraft 客户端（S5）。
 *
 * <p>要点：
 * <ul>
 *   <li>记住 {@code leaderId}，别每次都从 0 开始试（TestSpeed3A 会检查 RPC 次数）；</li>
 *   <li>{@code clientId} 随机、{@code seqId} 单调，**成功后才自增**；</li>
 *   <li>遇到 {@code !ok / ErrWrongLeader / ErrTimeout} 就换下一个节点重试。</li>
 * </ul>
 *
 * <p>线程模型：与 Go 版一致，一个 Clerk 只应由单个线程串行使用
 * （{@code seqId} 非原子，去重表的 {@code seqId <= last} 判据依赖这一点）。
 */
public class Clerk {

    static {
        // Clerk 先于 RPC 构造；在这里登记，避免首次编码时的 labgob 告警。
        LabGob.register(PutAppendArgs.class);
        LabGob.register(PutAppendReply.class);
        LabGob.register(GetArgs.class);
        LabGob.register(GetReply.class);
    }

    private static final long ROUND_BACKOFF_MS = 10;

    private final ClientEnd[] servers;
    private int leaderId = 0;
    private final long clientId = new java.security.SecureRandom().nextLong() & Long.MAX_VALUE;
    private long seqId = 0;

    public Clerk(ClientEnd[] servers) {
        this.servers = servers;
    }

    public String get(String key) {
        GetArgs args = new GetArgs();
        args.key = key;
        args.clientId = clientId;
        args.seqId = seqId;
        int attempts = 0;
        while (true) {
            int server = leaderId;
            GetReply reply = new GetReply();
            boolean ok = servers[server].call("KVServer.Get", args, reply);
            if (ok && (OK.equals(reply.err) || ERR_NO_KEY.equals(reply.err))) {
                seqId++;                        // 成功才自增
                return reply.value == null ? "" : reply.value;
            }
            // !ok / ErrWrongLeader / ErrTimeout：换下一个节点重试（seqId 不变）。
            leaderId = (leaderId + 1) % servers.length;
            if (++attempts % servers.length == 0) {
                pauseRound();
            }
        }
    }

    public void put(String key, String value) {
        putAppend(key, value, "Put");
    }

    public void append(String key, String value) {
        putAppend(key, value, "Append");
    }

    private void putAppend(String key, String value, String op) {
        PutAppendArgs args = new PutAppendArgs();
        args.key = key;
        args.value = value;
        args.op = op;
        args.clientId = clientId;
        args.seqId = seqId;
        int attempts = 0;
        while (true) {
            int server = leaderId;
            PutAppendReply reply = new PutAppendReply();
            boolean ok = servers[server].call("KVServer.PutAppend", args, reply);
            if (ok && OK.equals(reply.err)) {
                seqId++;                        // 成功才自增
                return;
            }
            // !ok / ErrWrongLeader / ErrTimeout：换下一个节点重试（seqId 不变）。
            leaderId = (leaderId + 1) % servers.length;
            if (++attempts % servers.length == 0) {
                pauseRound();
            }
        }
    }

    /** 整轮遍历全部副本均失败（例如正在选主或全员短暂不可达）时短暂退避，避免空转。 */
    private static void pauseRound() {
        try {
            Thread.sleep(ROUND_BACKOFF_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
