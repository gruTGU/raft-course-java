package course.kvraft;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * 单机 KV 状态机（对应 Go 版 state_machine.go）。
 *
 * <p><b>确定性要求</b>：同一命令在所有副本上必须产出相同结果，
 * 因此这里不能出现随机数、时间、依赖 map 遍历顺序的逻辑。
 */
public class MemoryKVStateMachine implements Serializable {

    private static final long serialVersionUID = 1L;

    public Map<String, String> kv = new HashMap<>();

    public String get(String key) {
        return kv.get(key);
    }

    public void put(String key, String value) {
        kv.put(key, value);
    }

    public void append(String key, String value) {
        kv.merge(key, value, String::concat);
    }
}
