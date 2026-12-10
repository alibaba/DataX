package com.alibaba.datax.common.testsupport;

import java.util.concurrent.Callable;
import java.util.function.Supplier;

/**
 * 集成测试统一的轮询等待工具（随 datax-common 的 test-jar 发布）。
 *
 * <p>相比裸 {@code Thread.sleep} / 手写 deadline 循环：</p>
 * <ul>
 *   <li>失败信息带「最后一次观测值」，容器慢/半死时能直接定位而不是干等超时；</li>
 *   <li>探测过程中的异常按「尚未就绪」处理并留痕，与容器启动早期的偶发连接失败兼容；</li>
 *   <li>超时抛 {@link AssertionError}，语义与用例断言一致。</li>
 * </ul>
 *
 * <p>注意与 Testcontainers 的分工：容器「进程就绪」用 {@code waitingFor(...)}；
 * 本工具面向就绪之后的「业务状态就绪」（如 Doris BE 上报磁盘、导入事务 publish 可见）。</p>
 */
public final class Await {

    private Await() {
    }

    /**
     * 轮询直到 condition 返回 true。
     *
     * @param description 等待目标的描述，用于超时报错
     * @param timeoutMs   超时毫秒数
     * @param intervalMs  轮询间隔毫秒数
     * @param condition   就绪条件；抛异常视为未就绪（异常信息计入最后一次观测）
     */
    public static void until(String description, long timeoutMs, long intervalMs,
                             Callable<Boolean> condition) {
        until(description, timeoutMs, intervalMs, condition, null);
    }

    /**
     * 轮询直到 condition 返回 true，超时信息附带 diagnostics 的当前值。
     *
     * @param diagnostics 可为 null；提供时超时前取一次现场（如 SHOW BACKENDS 输出、当前行数）
     */
    public static void until(String description, long timeoutMs, long intervalMs,
                             Callable<Boolean> condition, Supplier<String> diagnostics) {
        // nanoTime 单调时钟：wall-clock 受 NTP 跳变影响；interval 鈐到 1 防忙轮询
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        long interval = Math.max(1L, intervalMs);
        String last = "(尚未成功探测)";
        while (System.nanoTime() < deadline) {
            try {
                if (Boolean.TRUE.equals(condition.call())) {
                    return;
                }
                last = "条件未满足";
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("等待被中断: " + description, e);
            } catch (Exception e) {
                last = e.getClass().getSimpleName() + ": " + e.getMessage();
            }
            long remainMs = (deadline - System.nanoTime()) / 1_000_000L;
            sleep(Math.min(interval, Math.max(1L, remainMs)));
        }
        if (diagnostics != null) {
            try {
                last = diagnostics.get();
            } catch (Exception e) {
                last = last + "（diagnostics 获取失败: " + e + "）";
            }
        }
        throw new AssertionError("等待超时（" + timeoutMs + "ms）: " + description
                + "，最后一次观测: " + last);
    }

    /**
     * 轮询直到 actual 的当前值等于 expected，超时信息附带最后一次实际值。
     * 典型场景：导入后行数可见性（Doris publish、TDengine 落盘等）。
     */
    public static <T> void untilEquals(String description, long timeoutMs, long intervalMs,
                                       final T expected, Callable<T> actual) {
        until(description, timeoutMs, intervalMs, new Callable<Boolean>() {
            @Override
            public Boolean call() throws Exception {
                T value = actual.call();
                return expected == null ? value == null : expected.equals(value);
            }
        }, new Supplier<String>() {
            @Override
            public String get() {
                try {
                    return "expected=" + expected + " actual=" + actual.call();
                } catch (Exception e) {
                    return "expected=" + expected + " actual 探测失败: " + e;
                }
            }
        });
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("等待被中断", e);
        }
    }
}