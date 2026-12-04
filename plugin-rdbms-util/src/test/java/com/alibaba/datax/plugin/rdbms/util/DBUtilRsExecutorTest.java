package com.alibaba.datax.plugin.rdbms.util;

import org.junit.After;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.sql.ResultSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 覆盖 #2346：rsExecutors 线程池必须可以被释放，空闲 worker 必须能退出，
 * 且 asyncResultSetNext 超时后不能再永久占住唯一的 worker。
 */
public class DBUtilRsExecutorTest {

    @After
    public void tearDown() {
        DBUtil.releaseRsExecutor();
    }

    @SuppressWarnings("unchecked")
    private static ThreadLocal<ExecutorService> rsExecutorsField() throws Exception {
        Field field = DBUtil.class.getDeclaredField("rsExecutors");
        field.setAccessible(true);
        return (ThreadLocal<ExecutorService>) field.get(null);
    }

    /** 走 DBUtil 自己的创建路径，保证测的是真实实现而不是测试自己 new 的池 */
    private static ExecutorService currentPool() throws Exception {
        Method method = DBUtil.class.getDeclaredMethod("rsExecutor");
        method.setAccessible(true);
        return (ExecutorService) method.invoke(null);
    }

    @Test
    public void poolUsesZeroCoreThreadsSoWorkerCanExpire() throws Exception {
        DBUtil.releaseRsExecutor();
        ExecutorService pool = currentPool();

        assertTrue("rsExecutors 必须是 ThreadPoolExecutor", pool instanceof ThreadPoolExecutor);
        ThreadPoolExecutor executor = (ThreadPoolExecutor) pool;

        // core=0 是 worker 空闲后能自行退出的前提；固定为 1 会让 worker 永不退出
        assertEquals(0, executor.getCorePoolSize());
        assertEquals(1, executor.getMaximumPoolSize());
        assertTrue("keepAlive 必须 > 0", executor.getKeepAliveTime(TimeUnit.SECONDS) > 0);
    }

    @Test
    public void releaseDropsThreadLocalAndShutsPoolDown() throws Exception {
        ExecutorService pool = currentPool();
        assertFalse("刚创建的池不应是已关闭状态", pool.isShutdown());

        DBUtil.releaseRsExecutor();

        assertTrue("release 必须关闭线程池", pool.isShutdown());
        assertNull("release 必须从 ThreadLocal 中移除引用", rsExecutorsField().get());
    }

    @Test
    public void releaseIsIdempotentAndNextAccessRebuildsPool() throws Exception {
        DBUtil.releaseRsExecutor();
        DBUtil.releaseRsExecutor();

        ExecutorService first = currentPool();
        assertFalse(first.isShutdown());

        DBUtil.releaseRsExecutor();

        assertNull("释放后 ThreadLocal 必须为空", rsExecutorsField().get());
        ExecutorService second = currentPool();

        assertNotSame("释放后再次使用应重建线程池", first, second);
        assertFalse(second.isShutdown());
    }

    @Test
    public void idleWorkerThreadExitsAfterKeepAlive() throws Exception {
        ThreadPoolExecutor executor = (ThreadPoolExecutor) currentPool();
        // 把 keepAlive 调小，只为了不真的等 60s；测的是同一套退出机制
        executor.setKeepAliveTime(200L, TimeUnit.MILLISECONDS);

        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(false);
        DBUtil.asyncResultSetNext(rs);

        waitUntil(() -> executor.getPoolSize() == 0, 10_000L);
        assertEquals("空闲后 worker 必须退出，线程数回落为 0", 0, executor.getPoolSize());
    }

    @Test
    public void timeoutCancelsTaskInsteadOfKeepingWorkerPinned() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean interrupted = new AtomicBoolean(false);

        ResultSet blocking = mock(ResultSet.class);
        when(blocking.next()).thenAnswer(invocation -> {
            started.countDown();
            try {
                Thread.sleep(60_000L);
            } catch (InterruptedException e) {
                interrupted.set(true);
                throw e;
            }
            return false;
        });

        ThreadPoolExecutor executor = (ThreadPoolExecutor) currentPool();
        executor.setKeepAliveTime(200L, TimeUnit.MILLISECONDS);

        try {
            DBUtil.asyncResultSetNext(blocking, 1);
            fail("超时应当抛出 DataXException");
        } catch (Exception expected) {
            // 超时被包装成 DataXException，符合预期
        }

        assertTrue("前置条件：任务必须真的开始执行", started.await(5, TimeUnit.SECONDS));
        // 超时后必须 cancel(true)，否则 worker 会被这个任务永久占住
        waitUntil(interrupted::get, 5_000L);
        assertTrue("超时后必须 cancel(true)，worker 应收到中断", interrupted.get());

        // 关键回归：worker 不再常驻
        waitUntil(() -> executor.getPoolSize() == 0, 10_000L);
        assertEquals("空闲后 worker 线程数必须回落为 0", 0, executor.getPoolSize());
    }

    @Test
    public void normalPathStillReturnsNextResult() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true, false);

        assertTrue(DBUtil.asyncResultSetNext(rs));
        assertFalse(DBUtil.asyncResultSetNext(rs));
    }

    private interface Condition {
        boolean holds();
    }

    private static void waitUntil(Condition condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline && !condition.holds()) {
            Thread.sleep(20L);
        }
    }
}