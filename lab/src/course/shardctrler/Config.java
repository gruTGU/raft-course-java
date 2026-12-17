package course.shardctrler;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * 一份配置：分片 -> 组 的映射（对应 Go 的 shardctrler.Config）。
 *
 * <p><b>不可变</b>：一旦 append 进配置序列就再也不能改。所以每次变更都要
 * {@link #copy()} 出一份新的（尤其是 {@code groups} 这个 map 要深拷贝）。
 */
public class Config implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final int N_SHARDS = 10;

    public int num;
    public int[] shards = new int[N_SHARDS];
    public Map<Integer, List<String>> groups = new HashMap<>();

    public static Config defaultConfig() {
        Config c = new Config();
        c.num = 0;
        return c;
    }

    public Config copy() {
        Config c = new Config();
        c.num = num;
        c.shards = shards.clone();
        c.groups = new HashMap<>();
        for (Map.Entry<Integer, List<String>> e : groups.entrySet()) {
            c.groups.put(e.getKey(), new ArrayList<>(e.getValue()));
        }
        return c;
    }

    /** 均衡性检查用：gid -> 它负责的 shard 数。 */
    public Map<Integer, Integer> shardCounts() {
        Map<Integer, Integer> m = new TreeMap<>();
        for (int gid : shards) {
            m.merge(gid, 1, Integer::sum);
        }
        return m;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("Config{num=" + num + ", shards=[");
        for (int i = 0; i < N_SHARDS; i++) {
            sb.append(i == 0 ? "" : " ").append(shards[i]);
        }
        sb.append("], groups=").append(groups.keySet()).append("}");
        return sb.toString();
    }
}
