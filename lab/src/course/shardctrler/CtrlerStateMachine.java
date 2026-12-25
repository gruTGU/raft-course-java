package course.shardctrler;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * 配置中心状态机（S6）：维护不可变的配置历史序列 {@code configs[0..n]}。
 *
 * <p><b>确定性约束</b>：所有副本必须对相同的 Join/Leave/Move 序列计算出完全一致的分片映射，
 * 因此所有按 gid 遍历/选择的逻辑都显式按 gid 升序排序，搬运分片固定取列表首元素（按 shard 升序收集）。
 */
public class CtrlerStateMachine {

    public final List<Config> configs = new ArrayList<>();

    public CtrlerStateMachine() {
        configs.add(Config.defaultConfig());
    }

    /** 查询指定版本的配置副本；{@code num < 0} 或越界返回最新版本副本。 */
    public Config query(int num) {
        int idx = (num < 0 || num >= configs.size()) ? configs.size() - 1 : num;
        return configs.get(idx).copy();
    }

    /** 加入一个或多个副本组，并将分片均衡到任意两个非 0 组的分片数差 <= 1。 */
    public void join(Map<Integer, List<String>> servers) {
        Config next = nextConfig();
        if (servers != null) {
            for (Map.Entry<Integer, List<String>> e : servers.entrySet()) {
                Integer gid = e.getKey();
                List<String> list = e.getValue();
                if (gid == null || gid <= 0 || list == null || list.isEmpty()) {
                    continue;
                }
                next.groups.put(gid, new ArrayList<>(list));
            }
        }

        Map<Integer, List<Integer>> gidToShards = new TreeMap<>();
        for (Integer gid : next.groups.keySet()) {
            gidToShards.put(gid, new ArrayList<>());
        }
        for (int shard = 0; shard < Config.N_SHARDS; shard++) {
            int owner = next.shards[shard];
            gidToShards.computeIfAbsent(owner, k -> new ArrayList<>()).add(shard);
        }

        if (!next.groups.isEmpty()) {
            while (true) {
                int maxGid = gidWithMaxShards(gidToShards);
                int minGid = gidWithMinShards(gidToShards);
                if (maxGid < 0 || minGid < 0 || maxGid == minGid) {
                    break;
                }
                List<Integer> maxList = gidToShards.get(maxGid);
                List<Integer> minList = gidToShards.get(minGid);
                if (maxList == null || minList == null || maxList.isEmpty()) {
                    break;
                }
                // gid == 0 表示尚未分配的分片，必须优先全部搬空。
                if (maxGid != 0 && maxList.size() - minList.size() <= 1) {
                    break;
                }
                minList.add(maxList.remove(0));
            }
            for (Map.Entry<Integer, List<Integer>> e : gidToShards.entrySet()) {
                int gid = e.getKey();
                for (int shard : e.getValue()) {
                    next.shards[shard] = gid;
                }
            }
        }
        configs.add(next);
    }

    /** 移除指定副本组，将其释放的无主分片按序分配给当前分片最少的存活组。 */
    public void leave(List<Integer> gids) {
        Config next = nextConfig();
        if (gids != null) {
            for (Integer gid : gids) {
                if (gid != null) {
                    next.groups.remove(gid);
                }
            }
        }

        if (next.groups.isEmpty()) {
            for (int shard = 0; shard < Config.N_SHARDS; shard++) {
                next.shards[shard] = 0;
            }
            configs.add(next);
            return;
        }

        Map<Integer, List<Integer>> gidToShards = new TreeMap<>();
        for (Integer gid : next.groups.keySet()) {
            gidToShards.put(gid, new ArrayList<>());
        }
        List<Integer> orphans = new ArrayList<>();
        for (int shard = 0; shard < Config.N_SHARDS; shard++) {
            int owner = next.shards[shard];
            List<Integer> list = owner == 0 ? null : gidToShards.get(owner);
            if (list != null) {
                list.add(shard);
            } else {
                orphans.add(shard);
            }
        }
        for (int shard : orphans) {
            int minGid = gidWithMinShards(gidToShards);
            if (minGid < 0) {
                next.shards[shard] = 0;
            } else {
                gidToShards.get(minGid).add(shard);
                next.shards[shard] = minGid;
            }
        }
        configs.add(next);
    }

    /** 手工将指定分片指派给目标组，生成新版本配置；拒绝不存在或非法的目标 gid。 */
    public void move(int shard, int gid) {
        Config next = nextConfig();
        if (shard >= 0 && shard < Config.N_SHARDS && gid > 0 && next.groups.containsKey(gid)) {
            next.shards[shard] = gid;
        }
        configs.add(next);
    }

    private Config nextConfig() {
        Config latest = configs.get(configs.size() - 1).copy();
        latest.num = configs.size();
        return latest;
    }

    /**
     * 选择分片最多的组；若 gid 0 仍有未分配分片则优先返回 0。
     * 显式对 gid 排序以保证所有副本结果严格一致。
     */
    static int gidWithMaxShards(Map<Integer, List<Integer>> gidToShards) {
        List<Integer> gids = new ArrayList<>(gidToShards.keySet());
        gids.sort(Integer::compareTo);
        List<Integer> unassigned = gidToShards.get(0);
        if (unassigned != null && !unassigned.isEmpty()) {
            return 0;
        }
        int bestGid = -1;
        int bestCount = -1;
        for (int gid : gids) {
            if (gid == 0) {
                continue;
            }
            List<Integer> list = gidToShards.get(gid);
            int count = list == null ? 0 : list.size();
            if (count > bestCount) {
                bestCount = count;
                bestGid = gid;
            }
        }
        return bestGid;
    }

    /** 选择分片最少的非 0 组；显式对 gid 排序以保证确定性。 */
    static int gidWithMinShards(Map<Integer, List<Integer>> gidToShards) {
        List<Integer> gids = new ArrayList<>(gidToShards.keySet());
        gids.sort(Integer::compareTo);
        int bestGid = -1;
        int bestCount = Integer.MAX_VALUE;
        for (int gid : gids) {
            if (gid == 0) {
                continue;
            }
            List<Integer> list = gidToShards.get(gid);
            int count = list == null ? 0 : list.size();
            if (count < bestCount) {
                bestCount = count;
                bestGid = gid;
            }
        }
        return bestGid;
    }
}
