package course.labrpc;

/** RPC 使用方式错误（不是网络失败）。网络失败一律用 {@code Call} 返回 false 表示。 */
public class RpcException extends RuntimeException {
    public RpcException(String msg) {
        super(msg);
    }

    public RpcException(String msg, Throwable cause) {
        super(msg, cause);
    }
}
