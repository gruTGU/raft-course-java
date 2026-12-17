package course.shardkv;

import course.labrpc.ClientEnd;
import java.util.function.Function;

/** 分片 KV 客户端骨架（TODO S7）。 */
public class Clerk {
    public Clerk(ClientEnd[] ctrlers, Function<String, ClientEnd> makeEnd) {
    }

    public String get(String key) { throw new UnsupportedOperationException("TODO(S7)"); }
    public void put(String key, String value) { throw new UnsupportedOperationException("TODO(S7)"); }
    public void append(String key, String value) { throw new UnsupportedOperationException("TODO(S7)"); }
}
