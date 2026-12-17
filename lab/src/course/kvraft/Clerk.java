package course.kvraft;

import course.labrpc.ClientEnd;

/** kvraft 客户端骨架（TODO S5）。 */
public class Clerk {
    private final ClientEnd[] servers;

    public Clerk(ClientEnd[] servers) { this.servers = servers; }

    public String get(String key) { throw new UnsupportedOperationException("TODO(S5)"); }
    public void put(String key, String value) { throw new UnsupportedOperationException("TODO(S5)"); }
    public void append(String key, String value) { throw new UnsupportedOperationException("TODO(S5)"); }
}
