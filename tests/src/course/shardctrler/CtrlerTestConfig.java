package course.shardctrler;

import course.labrpc.ClientEnd;
import course.labrpc.Network;
import course.labrpc.Server;
import course.labstore.Persister;
import course.test.T;

import java.util.concurrent.atomic.AtomicInteger;

/** shardctrler 测试驱动。 */
public class CtrlerTestConfig {

    final T t;
    public final Network net = new Network();
    public final int n;
    public final Persister[] saved;
    public final ShardCtrler[] servers;
    public final boolean[] connected;
    private final AtomicInteger gen = new AtomicInteger();

    public CtrlerTestConfig(T t, int n, boolean unreliable) {
        this.t = t;
        this.n = n;
        this.saved = new Persister[n];
        this.servers = new ShardCtrler[n];
        this.connected = new boolean[n];
        for (int i = 0; i < n; i++) {
            saved[i] = new Persister();
            start1(i);
            connect(i);
        }
        net.setLongDelays(true);
        net.setReliable(!unreliable);
    }

    public void start1(int i) {
        crash1(i);
        int g = gen.incrementAndGet();
        ClientEnd[] ends = new ClientEnd[n];
        for (int j = 0; j < n; j++) {
            String name = "ctrler" + i + "-g" + g + "-" + j;
            ends[j] = net.makeEnd(name);
            net.connect(name, String.valueOf(j));
        }
        servers[i] = new ShardCtrler(ends, i, saved[i]);
        Server srv = net.makeServer();
        srv.addService("ShardCtrler", servers[i]);
        srv.addService("Raft", servers[i].getRaft());
        net.addServer(String.valueOf(i), srv);
        net.enableServer(String.valueOf(i), connected[i]);
    }

    public void crash1(int i) {
        if (servers[i] != null) {
            servers[i].kill();
            servers[i] = null;
        }
        net.deleteServer(String.valueOf(i));
        saved[i] = saved[i].copy();
    }

    public void connect(int i) {
        connected[i] = true;
        net.enableServer(String.valueOf(i), true);
    }

    public void disconnect(int i) {
        connected[i] = false;
        net.enableServer(String.valueOf(i), false);
    }

    public Clerk makeClerk() {
        int g = gen.incrementAndGet();
        ClientEnd[] ends = new ClientEnd[n];
        for (int j = 0; j < n; j++) {
            String name = "client" + g + "-" + j;
            ends[j] = net.makeEnd(name);
            net.connect(name, String.valueOf(j));
            net.enable(name, true);
        }
        return new Clerk(ends);
    }

    public void cleanup() {
        for (ShardCtrler s : servers) {
            if (s != null) {
                s.kill();
            }
        }
        net.cleanup();
    }
}
