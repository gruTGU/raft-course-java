package course.shardctrler;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** 配置中心状态机骨架（TODO S6）。 */
public class CtrlerStateMachine {
    public final List<Config> configs = new ArrayList<>();

    public CtrlerStateMachine() { configs.add(Config.defaultConfig()); }

    public Config query(int num) { throw new UnsupportedOperationException("TODO(S6)"); }
    public void join(Map<Integer, List<String>> servers) { throw new UnsupportedOperationException("TODO(S6)"); }
    public void leave(List<Integer> gids) { throw new UnsupportedOperationException("TODO(S6)"); }
    public void move(int shard, int gid) { throw new UnsupportedOperationException("TODO(S6)"); }
}
