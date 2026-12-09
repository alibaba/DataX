package com.alibaba.datax.plugin.writer.doriswriter;

import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * issue #1690 改名后的行为回归：{@code DorisWriterManager.asyncFlush()} 的
 * 「换 label 重试」判断从 {@code instanceof DorisWriterExcetion} 切换到
 * {@code instanceof DorisWriterException}，两种异常实例都必须触发同样的重试语义。
 *
 * <p>observer 用 mockConstruction 拦截（Manager 在构造器内部 new 它们）；
 * {@code checkIsStreamLoad} / {@code getLoadHost} 是真实静态方法且跑在 flush 线程上
 * （Mockito 静态 mock 跨线程无效），因此用 {@link FakeDorisFeEndpoint} 提供真实探测应答。</p>
 *
 * <p>label 必须在每次调用<b>当时</b>记录：asyncFlush 重试前会 {@code setLabel} 原地改写
 * 同一个 WriterTuple，事后用 ArgumentCaptor 读引用只能看到最终值。</p>
 */
class DorisWriterManagerRetryTest {

    /** 关闭定时 flush，避免调度线程在断言期间再推一批。 */
    private static Keys options(String loadUrl) {
        return new Keys(Configuration.from("{"
                + "\"username\":\"root\",\"password\":\"\","
                + "\"column\":[\"id\",\"name\"],"
                + "\"loadUrl\":[\"" + loadUrl + "\"],"
                + "\"labelPrefix\":\"retry_test_\","
                + "\"flushInterval\":600000,"
                + "\"connection\":[{"
                + "\"jdbcUrl\":\"jdbc:mysql://127.0.0.1:9030/retry_test\","
                + "\"selectedDatabase\":\"retry_test\","
                + "\"table\":[\"t\"]}]"
                + "}"));
    }

    private static void writeOneBatch(DorisWriterManager manager) throws Exception {
        manager.writeRecord("1\talice");
        // waitUtilDone=true：等异步 flush（含重试）真正结束再返回
        manager.flush("label-0", true);
    }

    /** 第一次调用抛指定异常并记录 label，之后成功；label 在调用当时快照。 */
    private static void failFirstThenSucceed(DorisStreamLoadObserver mock,
                                             List<String> labels,
                                             Exception firstFailure) throws Exception {
        AtomicInteger calls = new AtomicInteger();
        doAnswer(invocation -> {
            labels.add(((WriterTuple) invocation.getArgument(0)).getLabel());
            if (calls.getAndIncrement() == 0) {
                throw firstFailure;
            }
            return null;
        }).when(mock).streamLoad(any(WriterTuple.class));
    }

    private static void failFirstThenSucceed(DorisCopyIntoObserver mock,
                                             List<String> labels,
                                             Exception firstFailure) throws Exception {
        AtomicInteger calls = new AtomicInteger();
        doAnswer(invocation -> {
            labels.add(((WriterTuple) invocation.getArgument(0)).getLabel());
            if (calls.getAndIncrement() == 0) {
                throw firstFailure;
            }
            return null;
        }).when(mock).streamLoad(any(WriterTuple.class));
    }

    @Test
    @DisplayName("新类异常 needReCreateLabel=true：重试前更换 label")
    void canonicalExceptionTriggersLabelRecreate() throws Exception {
        List<String> labels = new CopyOnWriteArrayList<String>();
        try (FakeDorisFeEndpoint fe = FakeDorisFeEndpoint.start(false);
             MockedConstruction<DorisStreamLoadObserver> streamObservers =
                     mockConstruction(DorisStreamLoadObserver.class, (mock, ctx) ->
                             failFirstThenSucceed(mock, labels,
                                     new DorisWriterException("label aborted", true)));
             MockedConstruction<DorisCopyIntoObserver> ignored =
                     mockConstruction(DorisCopyIntoObserver.class)) {

            DorisWriterManager manager = new DorisWriterManager(options(fe.loadUrl()));
            try {
                writeOneBatch(manager);
            } finally {
                manager.close();
            }

            assertEquals(1, streamObservers.constructed().size());
            verify(streamObservers.constructed().get(0), times(2)).streamLoad(any(WriterTuple.class));
            assertEquals(2, labels.size());
            assertEquals("label-0", labels.get(0));
            assertNotEquals(labels.get(0), labels.get(1), "needReCreateLabel=true 必须更换 label");
            assertTrue(labels.get(1).startsWith("retry_test_"), "新 label 必须保留 labelPrefix");
        }
    }

    @Test
    @DisplayName("旧类（@Deprecated 别名）异常：instanceof 新类仍成立，重试行为不变")
    @SuppressWarnings("deprecation")
    void deprecatedAliasExceptionStillTriggersLabelRecreate() throws Exception {
        List<String> labels = new CopyOnWriteArrayList<String>();
        try (FakeDorisFeEndpoint fe = FakeDorisFeEndpoint.start(false);
             MockedConstruction<DorisStreamLoadObserver> streamObservers =
                     mockConstruction(DorisStreamLoadObserver.class, (mock, ctx) ->
                             failFirstThenSucceed(mock, labels,
                                     new DorisWriterExcetion("legacy label aborted", true)));
             MockedConstruction<DorisCopyIntoObserver> ignored =
                     mockConstruction(DorisCopyIntoObserver.class)) {

            DorisWriterManager manager = new DorisWriterManager(options(fe.loadUrl()));
            try {
                writeOneBatch(manager);
            } finally {
                manager.close();
            }

            verify(streamObservers.constructed().get(0), times(2)).streamLoad(any(WriterTuple.class));
            assertEquals(2, labels.size());
            assertEquals("label-0", labels.get(0));
            assertNotEquals(labels.get(0), labels.get(1),
                    "旧类别名抛出的异常必须与新类一样触发换 label");
            assertTrue(labels.get(1).startsWith("retry_test_"));
        }
    }

    @Test
    @DisplayName("needReCreateLabel=false：重试沿用原 label")
    void noRecreateFlagKeepsLabel() throws Exception {
        List<String> labels = new CopyOnWriteArrayList<String>();
        try (FakeDorisFeEndpoint fe = FakeDorisFeEndpoint.start(false);
             MockedConstruction<DorisStreamLoadObserver> streamObservers =
                     mockConstruction(DorisStreamLoadObserver.class, (mock, ctx) ->
                             failFirstThenSucceed(mock, labels,
                                     new DorisWriterException("transient failure", false)));
             MockedConstruction<DorisCopyIntoObserver> ignored =
                     mockConstruction(DorisCopyIntoObserver.class)) {

            DorisWriterManager manager = new DorisWriterManager(options(fe.loadUrl()));
            try {
                writeOneBatch(manager);
            } finally {
                manager.close();
            }

            verify(streamObservers.constructed().get(0), times(2)).streamLoad(any(WriterTuple.class));
            assertEquals(2, labels.size());
            assertEquals("label-0", labels.get(0));
            assertEquals("label-0", labels.get(1), "needReCreateLabel=false 不得更换 label");
        }
    }

    @Test
    @DisplayName("copy into 分支：新类异常同样触发换 label 重试")
    void copyIntoBranchHonorsRecreateFlag() throws Exception {
        List<String> labels = new CopyOnWriteArrayList<String>();
        // cloud 模式探测应答（307）→ checkIsStreamLoad=false → 走 copyIntoObserver
        try (FakeDorisFeEndpoint fe = FakeDorisFeEndpoint.start(true);
             MockedConstruction<DorisStreamLoadObserver> ignored =
                     mockConstruction(DorisStreamLoadObserver.class);
             MockedConstruction<DorisCopyIntoObserver> copyObservers =
                     mockConstruction(DorisCopyIntoObserver.class, (mock, ctx) ->
                             failFirstThenSucceed(mock, labels,
                                     new DorisWriterException("commit error", true)))) {

            DorisWriterManager manager = new DorisWriterManager(options(fe.loadUrl()));
            try {
                writeOneBatch(manager);
            } finally {
                manager.close();
            }

            assertEquals(1, copyObservers.constructed().size());
            verify(copyObservers.constructed().get(0), times(2)).streamLoad(any(WriterTuple.class));
            assertEquals(2, labels.size());
            assertEquals("label-0", labels.get(0));
            assertNotEquals(labels.get(0), labels.get(1));
            assertTrue(labels.get(1).startsWith("retry_test_"));
        }
    }

    @Test
    @DisplayName("重试耗尽：异步失败经 checkFlushException 向上抛出（原有语义不变）")
    void retriesExhaustedPropagatesFailure() throws Exception {
        try (FakeDorisFeEndpoint fe = FakeDorisFeEndpoint.start(false);
             MockedConstruction<DorisStreamLoadObserver> streamObservers =
                     mockConstruction(DorisStreamLoadObserver.class, (mock, ctx) ->
                             doThrow(new DorisWriterException("always failing", true))
                                     .when(mock).streamLoad(any(WriterTuple.class)));
             MockedConstruction<DorisCopyIntoObserver> ignored =
                     mockConstruction(DorisCopyIntoObserver.class)) {

            DorisWriterManager manager = new DorisWriterManager(options(fe.loadUrl()));
            try {
                assertThrows(RuntimeException.class, () -> writeOneBatch(manager));
            } finally {
                // close 也会 checkFlushException，同样抛出；忽略以完成资源清理
                try {
                    manager.close();
                } catch (RuntimeException expected) {
                    // flushException 已在上面向上抛出
                }
            }

            // maxRetries=3：共尝试 4 次
            verify(streamObservers.constructed().get(0), times(4)).streamLoad(any(WriterTuple.class));
        }
    }
}