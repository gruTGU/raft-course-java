package course.shardctrler;

import course.labrpc.ClientEnd;
import course.labstore.Persister;
import course.raft.ApplyMsg;
import course.raft.Raft;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

import static course.shardctrler.CtrlerCommon.*;

/** 配置中心服务端骨架（TODO S6）。 */
public class ShardCtrler {
    final int me;
    final Raft rf;
    final BlockingQueue<ApplyMsg> applyCh = new LinkedBlockingQueue<>();

    public ShardCtrler(ClientEnd[] servers, int me, Persister persister) {
        this.me = me;
        this.rf = new Raft(servers, me, persister, applyCh);
    }

    public Raft getRaft() { return rf; }

    public void Join(JoinArgs args, JoinReply reply) { reply.err = ERR_WRONG_LEADER; }
    public void Leave(LeaveArgs args, LeaveReply reply) { reply.err = ERR_WRONG_LEADER; }
    public void Move(MoveArgs args, MoveReply reply) { reply.err = ERR_WRONG_LEADER; }
    public void Query(QueryArgs args, QueryReply reply) { reply.err = ERR_WRONG_LEADER; }

    public void kill() { rf.kill(); }
}
