package course.shardkv;

import course.labrpc.ClientEnd;
import course.labstore.Persister;
import course.raft.ApplyMsg;
import course.raft.Raft;
import course.shardctrler.Config;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Function;

import static course.shardkv.ShardKvCommon.*;

/** 分片 KV 服务端骨架（TODO S7）。 */
public class ShardKV {
    public static final int N_SHARDS = Config.N_SHARDS;

    final int me;
    final int gid;
    final Raft rf;
    final int maxraftstate;
    final Function<String, ClientEnd> makeEnd;
    final BlockingQueue<ApplyMsg> applyCh = new LinkedBlockingQueue<>();

    public ShardKV(ClientEnd[] servers, int me, Persister persister, int maxraftstate,
                   int gid, ClientEnd[] ctrlers, Function<String, ClientEnd> makeEnd) {
        this.me = me;
        this.gid = gid;
        this.maxraftstate = maxraftstate;
        this.makeEnd = makeEnd;
        this.rf = new Raft(servers, me, persister, applyCh);
    }

    public Raft getRaft() { return rf; }
    public int gid() { return gid; }
    public void kill() { rf.kill(); }

    public static int key2shard(String key) {
        int shard = 0;
        if (key != null && !key.isEmpty()) {
            shard = (int) key.charAt(0);
        }
        return shard % N_SHARDS;
    }

    public void Get(GetArgs args, GetReply reply) { reply.err = ERR_WRONG_LEADER; }
    public void PutAppend(PutAppendArgs args, PutAppendReply reply) { reply.err = ERR_WRONG_LEADER; }
    public void GetShardsData(ShardOperationArgs args, ShardOperationReply reply) { reply.err = ERR_WRONG_LEADER; }
    public void DeleteShardsData(ShardOperationArgs args, ShardOperationReply reply) { reply.err = ERR_WRONG_LEADER; }
}
