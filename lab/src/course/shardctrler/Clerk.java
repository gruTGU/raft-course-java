package course.shardctrler;

import course.labrpc.ClientEnd;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static course.shardctrler.CtrlerCommon.*;

/**
 * 配置中心客户端（S6）。
 *
 * <p>四个方法共享同一个 clientId + seqId：请求失败（丢包 / 非 leader / 超时）就
 * 换一个副本重试，且 <b>重试携带同一个 seqId</b>；只有成功后才 seqId++。
 * 这样服务端的去重表能识别重试，Join/Leave/Move 的效果恰好一次。
 *
 * <p>Clerk 不是线程安全的：同一时刻只允许一个线程使用（与 kvraft.Clerk 相同）。
 */
public class Clerk {

    static {
        // 首次 RPC 编码前先登记类型，避免 labgob 的"没有 register"告警。
        course.labgob.LabGob.register(JoinArgs.class);
        course.labgob.LabGob.register(JoinReply.class);
        course.labgob.LabGob.register(LeaveArgs.class);
        course.labgob.LabGob.register(LeaveReply.class);
        course.labgob.LabGob.register(MoveArgs.class);
        course.labgob.LabGob.register(MoveReply.class);
        course.labgob.LabGob.register(QueryArgs.class);
        course.labgob.LabGob.register(QueryReply.class);
        course.labgob.LabGob.register(Op.class);
        course.labgob.LabGob.register(OpReply.class);
        course.labgob.LabGob.register(LastOperationInfo.class);
        course.labgob.LabGob.register(Config.class);
    }

    private final ClientEnd[] servers;
    private int leaderId = 0;
    private final long clientId = new java.security.SecureRandom().nextLong() & Long.MAX_VALUE;
    private long seqId = 0;

    public Clerk(ClientEnd[] servers) {
        this.servers = servers;
    }

    public Config query(int num) {
        return query(num, () -> false);
    }

    /** 后台任务可在重试之间取消查询。取消时返回 null。 */
    public Config query(int num, BooleanSupplier cancelled) {
        QueryArgs args = new QueryArgs();
        args.num = num;
        while (!cancelled.getAsBoolean()) {
            int id = leaderId;
            QueryReply reply = new QueryReply();
            boolean ok = servers[id].call("ShardCtrler.Query", args, reply);
            if (ok && OK.equals(reply.err) && reply.config != null) {
                return reply.config;
            }
            if (cancelled.getAsBoolean()) {
                return null;
            }
            rotateLeader(id);
        }
        return null;
    }

    public void join(Map<Integer, List<String>> groups) {
        JoinArgs args = new JoinArgs();
        args.servers = copyGroups(groups);
        args.clientId = clientId;
        args.seqId = seqId;
        while (true) {
            int id = leaderId;
            JoinReply reply = new JoinReply();
            boolean ok = servers[id].call("ShardCtrler.Join", args, reply);
            if (ok && OK.equals(reply.err)) {
                seqId++;
                return;
            }
            rotateLeader(id);
        }
    }

    public void leave(List<Integer> gids) {
        LeaveArgs args = new LeaveArgs();
        args.gids = new ArrayList<>();
        if (gids != null) {
            args.gids.addAll(gids);
        }
        args.clientId = clientId;
        args.seqId = seqId;
        while (true) {
            int id = leaderId;
            LeaveReply reply = new LeaveReply();
            boolean ok = servers[id].call("ShardCtrler.Leave", args, reply);
            if (ok && OK.equals(reply.err)) {
                seqId++;
                return;
            }
            rotateLeader(id);
        }
    }

    public void move(int shard, int gid) {
        MoveArgs args = new MoveArgs();
        args.shard = shard;
        args.gid = gid;
        args.clientId = clientId;
        args.seqId = seqId;
        while (true) {
            int id = leaderId;
            MoveReply reply = new MoveReply();
            boolean ok = servers[id].call("ShardCtrler.Move", args, reply);
            if (ok && OK.equals(reply.err)) {
                seqId++;
                return;
            }
            rotateLeader(id);
        }
    }

    /** 换一个副本（ErrWrongLeader / ErrTimeout / 网络失败都一样处理），稍等再试。 */
    private void rotateLeader(int failedId) {
        leaderId = (failedId + 1) % servers.length;
        try {
            Thread.sleep(20);
        } catch (InterruptedException e) {
            // 保留中断标志，让后台查询在下一次重试前退出。
            Thread.currentThread().interrupt();
        }
    }

    private static Map<Integer, List<String>> copyGroups(Map<Integer, List<String>> src) {
        Map<Integer, List<String>> dst = new HashMap<>();
        if (src == null) {
            return dst;
        }
        for (Map.Entry<Integer, List<String>> e : src.entrySet()) {
            if (e.getKey() == null) {
                continue;
            }
            List<String> servers = e.getValue();
            dst.put(e.getKey(), servers == null ? new ArrayList<>() : new ArrayList<>(servers));
        }
        return dst;
    }
}
