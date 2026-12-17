package course.shardctrler;

import course.labrpc.ClientEnd;
import java.util.List;
import java.util.Map;

/** 配置中心客户端骨架（TODO S6）。 */
public class Clerk {
    private final ClientEnd[] servers;

    public Clerk(ClientEnd[] servers) { this.servers = servers; }

    public Config query(int num) { throw new UnsupportedOperationException("TODO(S6)"); }
    public void join(Map<Integer, List<String>> groups) { throw new UnsupportedOperationException("TODO(S6)"); }
    public void leave(List<Integer> gids) { throw new UnsupportedOperationException("TODO(S6)"); }
    public void move(int shard, int gid) { throw new UnsupportedOperationException("TODO(S6)"); }
}
