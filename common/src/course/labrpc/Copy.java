package course.labrpc;

import java.lang.reflect.Field;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 把"过网线"后的回复对象逐字段拷回调用方持有的 reply 实例。
 *
 * <p>Go 里 {@code Call(svcMeth, &args, &reply)} 是"解码到指针"，Java 没有 out 参数，
 * 所以约定：**调用方先 new 一个空的 reply 对象**，由 labrpc 回填。
 * 因此所有 RPC 的 Reply 类必须有 public 无参构造 + 非 final 字段。
 */
final class Copy {

    private static final Map<Class<?>, Field[]> CACHE = new ConcurrentHashMap<>();

    private Copy() {
    }

    static void fieldsInto(Object src, Object dst) {
        if (src == null) {
            return;
        }
        if (!dst.getClass().isInstance(src)) {
            throw new RpcException("reply 类型不匹配: 期望 " + dst.getClass().getName()
                    + "，收到 " + src.getClass().getName());
        }
        Field[] fs = CACHE.computeIfAbsent(dst.getClass(), c -> {
            Field[] all = c.getFields();  // 只拷 public 字段，与 RPC 必须导出保持一致
            return all;
        });
        try {
            for (Field f : fs) {
                if (java.lang.reflect.Modifier.isStatic(f.getModifiers())) {
                    continue;
                }
                f.set(dst, f.get(src));
            }
        } catch (IllegalAccessException e) {
            throw new RpcException("回填 reply 失败: " + e.getMessage(), e);
        }
    }
}
