package course.shardkv;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

/** 错误码、RPC 结构、内部命令（对应 Go 版 shardkv/common.go）。 */
public final class ShardKvCommon {

    public static final String OK = "OK";
    public static final String ERR_NO_KEY = "ErrNoKey";
    public static final String ERR_WRONG_GROUP = "ErrWrongGroup";
    public static final String ERR_WRONG_LEADER = "ErrWrongLeader";
    public static final String ERR_TIMEOUT = "ErrTimeout";
    /** 配置序号不连续 / 迁移数据版本不匹配。 */
    public static final String ERR_WRONG_CONFIG = "ErrWrongConfig";
    /** 源组还没切到我需要的配置版本（配置变更进行中的正常状态）。 */
    public static final String ERR_NOT_READY = "ErrNotReady";

    public static final long CLIENT_REQUEST_TIMEOUT_MS = 500;
    public static final long FETCH_CONFIG_INTERVAL_MS = 100;
    public static final long SHARD_MIGRATION_INTERVAL_MS = 50;
    public static final long SHARD_GC_INTERVAL_MS = 50;


    private ShardKvCommon() {
    }

    // ------------------------------------------------------------------
    // 客户端 RPC
    // ------------------------------------------------------------------

    public static class PutAppendArgs implements Serializable {
        private static final long serialVersionUID = 1L;
        public String key;
        public String value;
        public String op;      // "Put" / "Append"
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
    }

    public static class GetReply implements Serializable {
        private static final long serialVersionUID = 1L;
        public String err = OK;
        public String value = "";
    }

    // ------------------------------------------------------------------
    // 组间迁移/GC RPC
    // ------------------------------------------------------------------

    public static class ShardOperationArgs implements Serializable {
        private static final long serialVersionUID = 1L;
        public int configNum;
        public List<Integer> shardIds;
    }

    public static class ShardOperationReply implements Serializable {
        private static final long serialVersionUID = 1L;
        public String err = OK;
        public int configNum;
        public Map<Integer, Map<String, String>> shardData;
        public Map<Long, LastOperationInfo> duplicateTable;
    }

    // ------------------------------------------------------------------
    // 状态机命令
    // ------------------------------------------------------------------

    public enum OpType {
        GET, PUT, APPEND
    }

    /** 客户端操作。 */
    public static class Op implements Serializable {
        private static final long serialVersionUID = 1L;
        public String key;
        public String value;
        public OpType type;
        public long clientId;
        public long seqId;
    }

    public static class OpReply implements Serializable {
        private static final long serialVersionUID = 1L;
        public String value = "";
        public String err = OK;
    }

    public static class LastOperationInfo implements Serializable {
        private static final long serialVersionUID = 1L;
        public long seqId;
        public OpReply reply;
    }

    /** 4 种命令复用同一条 Raft 日志（本 Lab 的核心设计）。 */
    public enum RaftCommandType {
        CLIENT_OPERATION, CONFIG_CHANGE, SHARD_MIGRATION, SHARD_GC
    }

    public static class RaftCommand implements Serializable {
        private static final long serialVersionUID = 1L;
        public RaftCommandType type;
        public Object data;

        public RaftCommand() {
        }

        public RaftCommand(RaftCommandType type, Object data) {
            this.type = type;
            this.data = data;
        }
    }

    /** 分片状态：决定"能不能服务"和"要不要迁移/清理"。 */
    public enum ShardStatus {
        NORMAL,     // 正常服务
        MOVE_IN,    // 需要从别组拉数据（不服务）
        MOVE_OUT,   // 等别组来拉，之后清理（不服务）
        GC          // 数据已就绪，等清理完成（可服务）
    }
}