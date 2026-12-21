package course.shardkv;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

import static course.shardkv.ShardKvCommon.ShardStatus;

/**
 * 单个分片的 KV 状态机（S7）。
 *
 * <p>每个 {@link ShardKV} 节点维护 10 个分片实例；每个分片除保存自己的 KV 映射外，
 * 还携带 {@link ShardStatus} 用于控制配置变更期间的服务资格、数据拉取与旧数据回收。
 *
 * <p><b>确定性要求</b>：所有读写只修改本分片内存 map，不依赖时间、随机数或 map 遍历顺序；
 * 组间迁移与快照必须通过 {@link #copyData()} / {@link #copy()} 返回深拷贝，
 * 避免与后续状态机变更共享底层引用。
 */
public class MemoryKVStateMachine implements Serializable {

    private static final long serialVersionUID = 1L;

    public Map<String, String> kv = new HashMap<>();
    public ShardStatus status = ShardStatus.NORMAL;

    public MemoryKVStateMachine() {
    }

    public String get(String key) {
        return kv.get(key);
    }

    public void put(String key, String value) {
        kv.put(key, value);
    }

    public void append(String key, String value) {
        kv.merge(key, value, String::concat);
    }

    /** 返回底层 KV 的独立副本（用于组间 GetShardsData 迁移，绝不泄漏内部引用）。 */
    public Map<String, String> copyData() {
        return kv == null ? new HashMap<>() : new HashMap<>(kv);
    }

    /** 返回包含 KV 副本与状态的分片深拷贝（用于快照序列化）。 */
    public MemoryKVStateMachine copy() {
        MemoryKVStateMachine c = new MemoryKVStateMachine();
        c.kv = copyData();
        c.status = status == null ? ShardStatus.NORMAL : status;
        return c;
    }
}
