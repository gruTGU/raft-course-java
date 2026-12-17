package course.labgob;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.NotSerializableException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 对应 Go 版 labgob：把对象编码成字节再解码，用来
 * <ol>
 *   <li>模拟"RPC 参数必须过网线"，调用方和被调方不共享对象引用；</li>
 *   <li>度量 RPC 字节数（TestRPCBytes 用）；</li>
 *   <li>持久化 Raft state 与快照。</li>
 * </ol>
 *
 * <p>与 Go 的差异：
 * <ul>
 *   <li>Go 的 gob 编解码器要求 {@code Register} 具体类型；Java 用
 *       {@link Serializable} 标记代替，{@link #register} 只做"是否登记过"的告警。</li>
 *   <li>Go 会警告"字段未导出 / Decode 到非零变量"；Java 对应的是
 *       "类没实现 Serializable / 类没 Register"，这两类都是真 bug。</li>
 * </ul>
 */
public final class LabGob {

    private static final Set<Class<?>> REGISTERED = Collections.newSetFromMap(new ConcurrentHashMap<>());
    private static final Set<Class<?>> WARNED = Collections.newSetFromMap(new ConcurrentHashMap<>());

    private LabGob() {
    }

    /** 等价于 Go 的 labgob.Register：登记要过网线/进快照的具体类型。 */
    public static void register(Class<?> c) {
        REGISTERED.add(c);
    }

    private static void check(Object o) {
        if (o == null) {
            return;
        }
        Class<?> c = o.getClass();
        if (c.isPrimitive() || o instanceof String || o instanceof Integer || o instanceof Long
                || o instanceof Boolean || o instanceof byte[] || c.isArray()) {
            return;
        }
        if (!(o instanceof Serializable)) {
            throw new IllegalArgumentException(
                    "labgob: " + c.getName() + " 不是 Serializable，无法编码。"
                            + "RPC 参数/回复、日志里的 command、快照对象都必须 implements Serializable");
        }
        if (!REGISTERED.contains(c) && WARNED.add(c)) {
            System.err.println("[labgob] warning: " + c.getName()
                    + " 没有 register，建议在启动时调用 LabGob.register(" + c.getSimpleName() + ".class)");
        }
    }

    public static byte[] encode(Object o) {
        check(o);
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(o);
            oos.flush();
            return bos.toByteArray();
        } catch (NotSerializableException e) {
            throw new IllegalArgumentException("labgob: 序列化失败（含不可序列化的字段）: " + e.getMessage(), e);
        } catch (IOException e) {
            throw new IllegalStateException("labgob: encode error", e);
        }
    }

    @SuppressWarnings("unchecked")
    public static <X> X decode(byte[] data) {
        if (data == null || data.length == 0) {
            return null;
        }
        try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(data))) {
            return (X) ois.readObject();
        } catch (IOException | ClassNotFoundException e) {
            throw new IllegalStateException("labgob: decode error", e);
        }
    }

    /**
     * 深拷贝：encode 后立刻 decode。
     * 用于模拟 RPC 的"参数过网线"，也用于快照编码。
     */
    public static <X> X copy(X o) {
        return decode(encode(o));
    }

    /** 编码后的字节数，用于 RPC 字节统计。 */
    public static int sizeOf(Object o) {
        return encode(o).length;
    }
}