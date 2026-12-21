package course.kvraft;

import course.labgob.LabGob;

import java.io.Serializable;

/** kvraft 的公共常量、错误码与 RPC 结构（对应 Go 版 common.go）。 */
public final class KvCommon {

    public static final String OK = "OK";
    public static final String ERR_NO_KEY = "ErrNoKey";
    public static final String ERR_WRONG_LEADER = "ErrWrongLeader";
    public static final String ERR_TIMEOUT = "ErrTimeout";

    /** 服务端等待 apply 的上限。必须大于"一次共识 + apply"的耗时。 */
    public static final long CLIENT_REQUEST_TIMEOUT_MS = 500;

    static {
        // 这些对象会过网线 / 进日志 / 进快照，登记一下（否则 labgob 只会告警，不影响功能）。
        LabGob.register(PutAppendArgs.class);
        LabGob.register(PutAppendReply.class);
        LabGob.register(GetArgs.class);
        LabGob.register(GetReply.class);
        LabGob.register(Op.class);
        LabGob.register(OpReply.class);
        LabGob.register(LastOperationInfo.class);
    }

    private KvCommon() {
    }

    public static class PutAppendArgs implements Serializable {
        private static final long serialVersionUID = 1L;
        public String key;
        public String value;
        public String op;        // "Put" / "Append"
        public long clientId;
        public long seqId;
    }

    public static class PutAppendReply implements Serializable {
        private static final long serialVersionUID = 1L;
        public String err = OK;
    }

    public static class GetArgs implements Serializable {
        private static final long serialVersionUID = 1L;
        public String key;
        // Get 不做去重，但带上 clientId/seqId 便于服务端等待者做 Op 内容比对（防同 index 串号）。
        public long clientId;
        public long seqId;
    }

    public static class GetReply implements Serializable {
        private static final long serialVersionUID = 1L;
        public String err = OK;
        public String value = "";
    }

    /** 状态机操作类型（Get 也走日志，见设计文档 03 §2.1）。 */
    public enum OpType {
        GET, PUT, APPEND
    }

    /** 进入 Raft 日志的命令。 */
    public static class Op implements Serializable {
        private static final long serialVersionUID = 1L;
        public String key;
        public String value;
        public OpType type;
        public long clientId;
        public long seqId;

        public Op() {
        }

        public Op(String key, String value, OpType type, long clientId, long seqId) {
            this.key = key;
            this.value = value;
            this.type = type;
            this.clientId = clientId;
            this.seqId = seqId;
        }

        @Override
        public String toString() {
            return type + "(" + key + "," + value + ")[" + clientId + ":" + seqId + "]";
        }
    }

    public static class OpReply implements Serializable {
        private static final long serialVersionUID = 1L;
        public String value = "";
        public String err = OK;
    }

    /** 去重表项：某客户端最后一条已应用的操作及其结果。 */
    public static class LastOperationInfo implements Serializable {
        private static final long serialVersionUID = 1L;
        public long seqId;
        public OpReply reply;
    }
}
