package course.shardkv;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

import static course.shardkv.ShardKvCommon.ShardStatus;

/** 分片 KV 状态机骨架（TODO S7）。 */
public class MemoryKVStateMachine implements Serializable {
    private static final long serialVersionUID = 1L;
    public Map<String, String> kv = new HashMap<>();
    public ShardStatus status = ShardStatus.NORMAL;

    public String get(String key) { throw new UnsupportedOperationException("TODO(S7)"); }
    public void put(String key, String value) { throw new UnsupportedOperationException("TODO(S7)"); }
    public void append(String key, String value) { throw new UnsupportedOperationException("TODO(S7)"); }
    public Map<String, String> copyData() { throw new UnsupportedOperationException("TODO(S7)"); }
    public MemoryKVStateMachine copy() { throw new UnsupportedOperationException("TODO(S7)"); }
}
