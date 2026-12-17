# 94 Java 中 interrupt 的引入意义与常见用途

> 前置阅读：[92-Java并发特性总览.md](92-Java并发特性总览.md) §2~§3。
> 本文件回答两个问题：为什么 Java 需要 `interrupt`？它通常用来干什么（以及不该干什么）？

---

## 一、它要解决的问题：线程不能被"强杀"

JDK 1.0 提供过三把"直接控制线程"的刀，后来全被废掉，原因都是**安全性**：

| API | 为什么被废弃 |
| --- | --- |
| `Thread.stop()` | 在**任意指令点**抛 `ThreadDeath`，线程会在"给对象改了半个字段、还持有锁"的状态下消失，锁被释放，其它线程看到**不一致的中间状态** |
| `Thread.suspend()` / `resume()` | 挂起时**不释放持有的锁**，等于把临界区永久占住 → 极易死锁 |

（较新 JDK 中它们已直接抛 `UnsupportedOperationException`：JDK 14 起 `suspend/resume`，JDK 20 起 `stop`。）

于是 Java 的选择是：**不给强杀，只给"请求停止"**。这就是 `interrupt()`：

> 它不终止线程，只是把一个"请停下来"的**布尔标志**置位，
> 并唤醒该线程正在等待的、**可中断的**阻塞点。

线程是否停、什么时候停、怎么收尾，**由被中断方自己决定**——这叫**协作式取消（cooperative cancellation）**。

---

## 二、精确语义（三条规则，必须记住）

```
① interrupt()：置位中断标志；若线程阻塞在可中断点 → 立即返回/抛 InterruptedException
② 抛出 InterruptedException 的同时，中断标志被清除
③ 非阻塞代码（纯计算）不会被打断，必须自己查标志
```

推论：

```java
// 若进入 sleep 前标志已置位，sleep 会"立刻"抛异常（不是等满时长）
Thread.currentThread().interrupt();
try { Thread.sleep(10_000); } catch (InterruptedException e) { /* 立刻到这里 */ }
```

这个"进入阻塞点先检查标志"的行为，是**中断不会丢失**的关键设计。

### 会 / 不会抛 `InterruptedException` 的 API

| 会抛（可中断） | 不会抛（不可中断） |
| --- | --- |
| `Object.wait()`、`Thread.sleep()`、`Thread.join()` | `synchronized` 抢锁（只会被置标志，抢到后才在下一个阻塞点抛） |
| `BlockingQueue.take/put/poll/offer(timeout)` | CPU 密集计算 |
| `Lock.lockInterruptibly()`、`Condition.await()` | `InputStream.read()`（普通 BIO） |
| `Future.get()/get(timeout)` | `ReentrantLock.lock()`（普通版） |
| `Selector.select()`、`InterruptibleChannel` 的 I/O | — |

`wait()` 有个额外细节：被中断时**必须先重新获得 monitor** 才能抛出异常，
所以如果锁被别人长期占着，异常会延迟——这就是为什么本项目的 `kill()` 是
"先 `notifyAll()` 再 `interrupt()`"。

---

## 三、引入 interrupt 的意义（四个层面）

### 1. 安全：取消必须发生在"对象状态一致"的时刻

`stop()` 会在任意点杀死线程；`interrupt()` 只把"取消请求"交给线程，
线程在**自己选定的安全点**（循环边界、`catch` 块）退出，并保证：

- 该释放的资源都释放了；
- 该恢复的状态都恢复了；
- 锁在一致状态下被释放。

### 2. 可组合：让"可取消"成为库的契约

`InterruptedException` 是 **checked exception**，这是刻意的：

> 只要你的方法可能阻塞，就必须在签名上写 `throws InterruptedException`，
> 编译器强制每个调用者**面对"我被取消了怎么办"**这个问题。

代价是"污染签名"（最常被吐槽的地方，`CompletableFuture` 等异步 API 就是为了绕开它），
收益是不会有人**无意中**忽略取消。对比：Go 里 `ctx.Done()` 是可选参数，容易漏；Java 里漏不了。

### 3. 解耦：取消方不需要了解被取消方

发起方只需 `t.interrupt()`，不必知道对方在 `sleep`、在等锁、还是在等队列——
这是"**线程级**信号"，而不是"共享一个自定义 cancel 标志"的私有协议。
`ExecutorService.shutdownNow()` 就是靠它一次性打断整个池。

### 4. 可用性：支撑所有"超时/取消"的基础设施

`Future.get(timeout)` 超时、`tryLock(timeout)`、`invokeAll(timeout)`、
gRPC/HTTP 客户端的 deadline 传播、Tomcat/Spring 线程池优雅停机，
底层几乎都是"interrupt 唤醒阻塞线程 + 对方检查标志退出"。

后来 Loom 的虚拟线程也沿用同一套语义（`Thread.interrupt()` 依旧有效），
说明这个模型是长期正确的抽象。

---

## 四、常见用途（按场景）

| 场景 | 用法 | 备注 |
| --- | --- | --- |
| **停止服务组件** | `while (!stopped) { ... }` + `interrupt()` | 本项目 `Raft.kill()`：`dead.set + notifyAll + interrupt` |
| **线程池停机** | `shutdownNow()` → worker 被 interrupt | 需要 worker 里的循环响应 IE |
| **超时控制** | `future.get(1, SECONDS)` 超时后 `future.cancel(true)` | `cancel(true)` 的 `true` 就是"用 interrupt 打断" |
| **可中断等锁** | `lock.lockInterruptibly()` | 避免"等锁等到死" |
| **生产者-消费者收尾** | 消费者 `take()` 被中断 → 退出循环 | 比"投毒丸"更直接 |
| **等待外部事件** | `wait()/join()` 被中断 → 放弃等待 | |
| **NIO** | 线程阻塞在 `InterruptibleChannel` 上被中断 → 通道关闭并抛 `ClosedByInterruptException` | 特例：会**关闭通道**，不只是标志位 |
| **框架层取消传播** | 上游 deadline 到期 → 中断下游阻塞线程 | RPC 框架普遍做法 |
| **清理标志** | `Thread.interrupted()` 读并清 | 只在自己"接手中断"时用，别乱清 |

---

## 五、四种标准写法

### ① 传播（能抛就抛）

```java
public void doWork() throws InterruptedException {
    queue.take();
}
```

### ② 恢复（不能抛时，把"我被中断了"还回去）

```java
try {
    queue.poll(60, TimeUnit.SECONDS);
} catch (InterruptedException e) {
    Thread.currentThread().interrupt();   // 恢复标志
    return;                               // 放弃本次操作
}
```

### ③ 退出（长循环 = 组件生命周期）

```java
while (!killed()) {
    try { msg = applyCh.take(); }
    catch (InterruptedException e) { return; }   // 收到取消，干净退出
}
```

### ④ `finally` 里清理时的顺序陷阱

```java
boolean interrupted = false;
try {
    doSomething();
} catch (InterruptedException e) {
    interrupted = true;          // 先记住
} finally {
    closeQuietly();              // 清理（别让标志已置位导致清理里的阻塞调用立刻抛）
    if (interrupted) Thread.currentThread().interrupt();   // ★ 最后再恢复
}
```

如果先恢复标志再清理，清理里的 `sleep/close/await` 会**立刻**抛 IE，导致清理失败。

---

## 六、反模式清单

| 反模式 | 后果 |
| --- | --- |
| `catch (InterruptedException e) { }` | 取消信号永久丢失，线程变"幽灵线程"，进程无法退出 |
| `catch (InterruptedException e) { e.printStackTrace(); }` 然后继续 `while(true)` | 同上，只是多打了日志 |
| 用 `Thread.interrupted()` "检查一下" | 顺手清除了标志，上层再也看不到 |
| 期望 `interrupt()` 能停 CPU 密集循环 | 不会，必须自己查标志（`while(!dead)`） |
| 把 interrupt 当业务事件通道（用它传消息/触发动作） | 语义错位：某些阻塞 API 会清标志，事件会丢 |
| `stop()` / `suspend()` | 已不可用，且语义不安全 |
| 中断后无限 `join()` | 可能永久阻塞；应使用 `join(timeout)` |
| 在 `finally` 里先恢复标志再清理 | 清理被立即中断（见 §五④） |

---

## 七、和 Go 的 `context` 对照

| | Go | Java |
| --- | --- | --- |
| 取消信号 | `ctx.Done()` channel / `close(ch)` | per-thread 中断标志 |
| 阻塞点感知 | `select { case <-ctx.Done(): }` 必须手写 | **库强制**：阻塞 API 直接抛 `InterruptedException` |
| 传播方式 | 显式传 `ctx` 参数（树形、可带值、可带 deadline） | 隐式（线程局部）+ 需手动"恢复标志"向上传播 |
| 强杀 | 不存在 | 也不存在（`stop()` 已废） |
| 超时 | `context.WithTimeout` | `Future.get(timeout)` / `interrupt` + 自建计时 |

**共同点**：都只能"请求停"，都不能"保证立刻停"。
**差异**：Go 用参数显式传递取消作用域，Java 用线程状态隐式传播——
所以 Java 里**"恢复中断标志"等价于 Go 里把 ctx 继续往下传**，这是最关键的一条对应关系。

---

## 八、一句话总结

`interrupt` 的意义不是"立刻停掉线程"，而是：

> **给一个可能正阻塞在任意等待点的线程，投递一个安全、可观察、可传播的"请停止"请求，
> 并让所有阻塞 API 在语言层面强制调用者处理这个请求。**

它替代了不安全的 `stop()`，代价是每个阻塞调用都要面对 `InterruptedException`——
这也正是判断一个 Java 多线程实现（包括本项目的 Raft）是否可靠的试金石。