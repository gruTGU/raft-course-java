package course.kvraft;

import course.labrpc.ClientEnd;
import course.labstore.Persister;
import course.raft.ApplyMsg;
import course.raft.Raft;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

import static course.kvraft.KvCommon.*;

/** kvraft 服务端骨架（TODO S5）。 */
public class KVServer {
    final int me;
    final Raft rf;
    final BlockingQueue<ApplyMsg> applyCh = new LinkedBlockingQueue<>();
    final int maxraftstate;

    public KVServer(ClientEnd[] servers, int me, Persister persister, int maxraftstate) {
        this.me = me;
        this.maxraftstate = maxraftstate;
        this.rf = new Raft(servers, me, persister, applyCh);
    }

    public Raft getRaft() { return rf; }

    public void Get(GetArgs args, GetReply reply) { reply.err = ERR_WRONG_LEADER; }

    public void PutAppend(PutAppendArgs args, PutAppendReply reply) { reply.err = ERR_WRONG_LEADER; }

    public void kill() { rf.kill(); }
}
