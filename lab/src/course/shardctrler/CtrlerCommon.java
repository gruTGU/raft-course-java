package course.shardctrler;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

/** 错误码、RPC 结构与内部命令（对应 Go 版 shardctrler/common.go）。 */
public final class CtrlerCommon {

    public static final String OK = "OK";
    public static final String ERR_WRONG_LEADER = "ErrWrongLeader";
    public static final String ERR_TIMEOUT = "ErrTimeout";

    public static final long CLIENT_REQUEST_TIMEOUT_MS = 500;

    private CtrlerCommon() {
    }

    public enum OpType {
        JOIN, LEAVE, MOVE, QUERY
    }

    public static class JoinArgs implements Serializable {
        private static final long serialVersionUID = 1L;
        public Map<Integer, List<String>> servers;
        public long clientId;
        public long seqId;
    }

    public static class JoinReply implements Serializable {
        private static final long serialVersionUID = 1L;
        public String err = OK;
    }

    public static class LeaveArgs implements Serializable {
        private static final long serialVersionUID = 1L;
        public List<Integer> gids;
        public long clientId;
        public long seqId;
    }

    public static class LeaveReply implements Serializable {
        private static final long serialVersionUID = 1L;
        public String err = OK;
    }

    public static class MoveArgs implements Serializable {
        private static final long serialVersionUID = 1L;
        public int shard;
        public int gid;
        public long clientId;
        public long seqId;
    }

    public static class MoveReply implements Serializable {
        private static final long serialVersionUID = 1L;
        public String err = OK;
    }

    public static class QueryArgs implements Serializable {
        private static final long serialVersionUID = 1L;
        public int num;   // -1 表示要最新
    }

    public static class QueryReply implements Serializable {
        private static final long serialVersionUID = 1L;
        public String err = OK;
        public Config config;
    }

    /** 进入 Raft 日志的命令：四个 RPC 复用同一个结构。 */
    public static class Op implements Serializable {
        private static final long serialVersionUID = 1L;
        public OpType type;
        public Map<Integer, List<String>> servers;   // JOIN
        public List<Integer> gids;                   // LEAVE
        public int shard;                            // MOVE
        public int gid;                              // MOVE
        public int num;                              // QUERY
        public long clientId;
        public long seqId;
        /**
         * 一次 RPC 调用的唯一标识：只用来把 apply 的结果交还给本次等待者。
         * 不参与状态机、不参与去重（去重仍看 clientId+seqId）；乱序/换主后
         * 同一日志下标可能对应另一条命令，靠它避免把别人的结果回给旧等待者。
         */
        public long requestId;
    }

    public static class OpReply implements Serializable {
        private static final long serialVersionUID = 1L;
        public Config config;
        public String err = OK;
    }

    public static class LastOperationInfo implements Serializable {
        private static final long serialVersionUID = 1L;
        public long seqId;
        public OpReply reply;
    }
}
