package com.alibaba.datax.core.taskgroup;

import com.alibaba.datax.common.constant.PluginType;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.statistics.communication.Communication;
import com.alibaba.datax.core.statistics.communication.LocalTGCommunicationManager;
import com.alibaba.datax.core.statistics.communication.CommunicationTool;
import com.alibaba.datax.core.taskgroup.runner.ReaderRunner;
import com.alibaba.datax.core.taskgroup.runner.WriterRunner;
import com.alibaba.datax.core.util.FrameworkErrorCode;
import com.alibaba.datax.core.util.container.LoadUtil;
import com.alibaba.datax.dataxservice.face.domain.enums.State;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mockStatic;

/**
 * TaskGroupContainer 是"一个 channel 内 reader/writer 1:1 跑任务"的调度单元。
 * 这里用 mockStatic 隔离插件 jar 加载（LoadUtil），配合内存版假插件真实验证：
 * 1. 正常任务的 record 会经 channel 流转到 writer；
 * 2. 插件异常会让 taskGroup 失败并抛出带错误码的异常；
 * 3. 支持 failover 的 writer 首次失败后会被重试。
 */
public class TaskGroupContainerTest {

    /** 每个 writer 插件实例消费到的记录数（按 taskId 汇总） */
    private static final AtomicInteger WRITER_RECORDS = new AtomicInteger(0);
    /** writer 插件实例化次数，用于验证 failover 重试 */
    private static final AtomicInteger WRITER_INIT_TIMES = new AtomicInteger(0);
    /** 标记 reader 是否要抛异常 */
    private static volatile boolean readerShouldFail = false;
    /** 标记 writer 前 N 个实例要失败 */
    private static volatile int writerFailTimes = 0;
    /** 标记 writer 是否支持 failover */
    private static volatile boolean writerSupportFailOver = false;
    /** 标记 reader 是否在 post 阶段（writer 已成功之后）再抛异常 */
    private static volatile boolean readerShouldFailInPost = false;
    /** 空转的 taskId：它的 reader 先睡一段时间，用来把 taskGroup 拖住，避免容器提前收敛 */
    private static final int KEEP_ALIVE_TASK_ID = 1;
    /** 空转时长（毫秒） */
    private static final long KEEP_ALIVE_MILLIS = 1500L;
    /** post 阶段失败前的等待时长（毫秒），要大于容器的轮询间隔 */
    private static final long POST_FAIL_DELAY_MILLIS = 300L;

    /**
     * master 上统计注册表按 runScope 分桶（同一 JVM 跑多个 job 时互不干扰），
     * 真实运行时由 JobContainer 生成 UUID 并写入 job 配置；这里用固定值便于断言。
     */
    private static final String RUN_SCOPE = "taskgroup-container-test";

    private MockedStatic<LoadUtil> loadUtilMock;

    @BeforeEach
    public void setUp() {
        WRITER_RECORDS.set(0);
        WRITER_INIT_TIMES.set(0);
        readerShouldFail = false;
        writerFailTimes = 0;
        writerSupportFailOver = false;
        readerShouldFailInPost = false;

        // 正常应由 JobContainer 在调度前注册 taskGroup 的 Communication
        LocalTGCommunicationManager.registerTaskGroupCommunication(RUN_SCOPE, 0, new Communication());

        loadUtilMock = mockStatic(LoadUtil.class);
        // 不加载真实插件 jar：reader/writer 的 runner 直接由内存假插件构造
        loadUtilMock.when(() -> LoadUtil.getJarLoader(any(PluginType.class), anyString()))
                .thenReturn(null);
        loadUtilMock.when(() -> LoadUtil.loadPluginRunner(any(PluginType.class), anyString()))
                .thenAnswer(invocation -> {
                    PluginType type = invocation.getArgument(0);
                    if (type == PluginType.READER) {
                        return new ReaderRunner(new FakeReaderTask());
                    }
                    return new WriterRunner(new FakeWriterTask());
                });
    }

    @AfterEach
    public void tearDown() {
        loadUtilMock.close();
        LocalTGCommunicationManager.clear(RUN_SCOPE);
    }

    private static Configuration taskGroupConfig(String extraSetting) {
        return Configuration.from("{\n" +
                "  \"core\": {\n" +
                "    \"container\": {\"job\": {\"id\": 1, \"runScope\": \"" + RUN_SCOPE + "\"}," +
                " \"taskGroup\": {\"id\": 0, \"channel\": 1,\n" +
                "      \"sleepInterval\": 5, \"reportInterval\": 20},\n" +
                "      \"task\": {\"failOver\": {\"maxRetryTimes\": 2, \"retryIntervalInMsec\": 0,\n" +
                "        \"maxWaitInMsec\": 5000}}},\n" +
                "    \"transport\": {\"channel\": {\"class\": " +
                "\"com.alibaba.datax.core.transport.channel.memory.MemoryChannel\",\n" +
                "      \"capacity\": 16, \"byteCapacity\": 1048576},\n" +
                "      \"exchanger\": {\"bufferSize\": 4}},\n" +
                "    \"statistics\": {\"collector\": {\"plugin\": {\"taskClass\": " +
                "\"com.alibaba.datax.core.statistics.plugin.task.StdoutPluginCollector\"}}}\n" +
                "  },\n" +
                "  \"job\": {\"content\": [{\"taskId\": 0,\n" +
                "    \"reader\": {\"name\": \"fakeReader\", \"parameter\": {}},\n" +
                "    \"writer\": {\"name\": \"fakeWriter\", \"parameter\": {}}}]}" +
                (extraSetting == null ? "" : ", " + extraSetting) +
                "}");
    }

    /**
     * 两个 task 的 taskGroup 配置：channel 数为 2，两个 task 同时跑。
     * taskId=1 的 reader 会先空转 {@link #KEEP_ALIVE_MILLIS}，把 taskGroup 拖住，
     * 避免容器在另一个 task 失败之前就收敛退出。
     */
    private static Configuration twoTaskGroupConfig() {
        return Configuration.from("{\n" +
                "  \"core\": {\n" +
                "    \"container\": {\"job\": {\"id\": 1, \"runScope\": \"" + RUN_SCOPE + "\"}," +
                " \"taskGroup\": {\"id\": 0, \"channel\": 2,\n" +
                "      \"sleepInterval\": 5, \"reportInterval\": 20},\n" +
                "      \"task\": {\"failOver\": {\"maxRetryTimes\": 2, \"retryIntervalInMsec\": 0,\n" +
                "        \"maxWaitInMsec\": 5000}}},\n" +
                "    \"transport\": {\"channel\": {\"class\": " +
                "\"com.alibaba.datax.core.transport.channel.memory.MemoryChannel\",\n" +
                "      \"capacity\": 16, \"byteCapacity\": 1048576},\n" +
                "      \"exchanger\": {\"bufferSize\": 4}},\n" +
                "    \"statistics\": {\"collector\": {\"plugin\": {\"taskClass\": " +
                "\"com.alibaba.datax.core.statistics.plugin.task.StdoutPluginCollector\"}}}\n" +
                "  },\n" +
                "  \"job\": {\"content\": [{\"taskId\": 0,\n" +
                "    \"reader\": {\"name\": \"fakeReader\", \"parameter\": {}},\n" +
                "    \"writer\": {\"name\": \"fakeWriter\", \"parameter\": {}}},\n" +
                "   {\"taskId\": 1,\n" +
                "    \"reader\": {\"name\": \"fakeReader\", \"parameter\": {}},\n" +
                "    \"writer\": {\"name\": \"fakeWriter\", \"parameter\": {}}}]}" +
                "}");
    }

    @Test
    @DisplayName("正常任务：记录从 reader 经 channel 流到 writer，状态为 SUCCEEDED")
    public void testTaskSucceeded() {
        TaskGroupContainer container = new TaskGroupContainer(taskGroupConfig(null));
        assertEquals(1L, container.getJobId());
        assertEquals(0, container.getTaskGroupId());

        container.start();

        assertEquals(3, WRITER_RECORDS.get(), "writer 应消费 reader 产生的全部记录");
        Communication communication = LocalTGCommunicationManager.getTaskGroupCommunication(RUN_SCOPE, 0);
        assertEquals(State.SUCCEEDED, communication.getState());
        assertTrue(communication.isFinished());
        assertTrue(communication.getLongCounter(CommunicationTool.READ_SUCCEED_RECORDS) > 0);
    }

    @Test
    @DisplayName("一个 task 失败时，关闭同组仍在运行的 reader 和 writer")
    public void testCancelSiblingOnFailure() throws InterruptedException {
        assertWorkersCancelled(false);
    }

    @Test
    @DisplayName("调度器中断 taskGroup 时，关闭仍在运行的 reader 和 writer")
    public void testCancelWorkersOnInterrupt() throws InterruptedException {
        assertWorkersCancelled(true);
    }

    private void assertWorkersCancelled(boolean interruptGroup) throws InterruptedException {
        Thread groupThread = Thread.currentThread();
        int blockedTaskId = interruptGroup ? 0 : 1;
        IllegalStateException failure = new IllegalStateException("sibling failed");
        // 等待本 task 的 writer（中断场景）或相邻 task 的两个线程（失败场景）进入插件。
        CountDownLatch started = new CountDownLatch(interruptGroup ? 1 : 2);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(2);
        ConcurrentLinkedQueue<Thread> workers = new ConcurrentLinkedQueue<>();
        Runnable block = () -> {
            workers.add(Thread.currentThread());
            started.countDown();
            try {
                release.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                interrupted.countDown();
                throw new IllegalStateException("worker interrupted", e);
            }
        };
        loadUtilMock.when(() -> LoadUtil.loadPluginRunner(PluginType.WRITER, "fakeWriter"))
                .thenAnswer(invocation -> new WriterRunner(new FakeWriterTask() {
                    @Override
                    public void startWrite(RecordReceiver receiver) {
                        if (getTaskId() == blockedTaskId) {
                            block.run();
                        } else {
                            super.startWrite(receiver);
                        }
                    }
                }));
        loadUtilMock.when(() -> LoadUtil.loadPluginRunner(PluginType.READER, "fakeReader"))
                .thenAnswer(invocation -> new ReaderRunner(new FakeReaderTask() {
                    @Override
                    public void startRead(RecordSender sender) {
                        if (!interruptGroup && getTaskId() == blockedTaskId) {
                            block.run();
                            return;
                        }
                        try {
                            assertTrue(started.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            throw new IllegalStateException(e);
                        }
                        if (interruptGroup) {
                            groupThread.interrupt();
                            block.run();
                        } else {
                            throw failure;
                        }
                    }
                }));

        TaskGroupContainer container = new TaskGroupContainer(
                interruptGroup ? taskGroupConfig(null) : twoTaskGroupConfig());
        try {
            DataXException error = assertThrows(DataXException.class, container::start);
            if (interruptGroup) {
                assertTrue(error.getCause() instanceof InterruptedException);
            } else {
                assertSame(failure, error.getCause());
            }
            assertTrue(interrupted.await(2, TimeUnit.SECONDS), "reader 和 writer 都应收到中断");
            for (Thread worker : workers) {
                worker.join(2000);
                assertFalse(worker.isAlive(), worker.getName());
            }
            Communication report = LocalTGCommunicationManager.getTaskGroupCommunication(RUN_SCOPE, 0);
            assertEquals(State.FAILED, report.getState());
            assertSame(error.getCause(), report.getThrowable());
            assertNull(TaskMonitor.getInstance().getTaskCommunication(blockedTaskId));
        } finally {
            release.countDown();
        }
    }

    @Test
    @DisplayName("taskGroup 汇报：写入记录数等于真实数据条数（结束哨兵不计入），且带有速率")
    public void testReportStatisticsExcludeTerminateRecord() {
        TaskGroupContainer container = new TaskGroupContainer(taskGroupConfig(null));

        container.start();

        Communication communication = LocalTGCommunicationManager.getTaskGroupCommunication(RUN_SCOPE, 0);
        // reader 产生 3 条真实数据，结束哨兵不算一条写入记录
        assertEquals(3L, communication.getLongCounter(CommunicationTool.READ_SUCCEED_RECORDS));
        assertEquals(3L, communication.getLongCounter(CommunicationTool.WRITE_RECEIVED_RECORDS));
        assertEquals(3L, CommunicationTool.getWriteSucceedRecords(communication));
        // 任务收尾时的汇报不应把速率覆盖成 0
        assertTrue(communication.getLongCounter(CommunicationTool.BYTE_SPEED) > 0,
                "byteSpeed 应为正数，实际为 " + communication.getLongCounter(CommunicationTool.BYTE_SPEED));
        assertTrue(communication.getLongCounter(CommunicationTool.RECORD_SPEED) > 0,
                "recordSpeed 应为正数，实际为 " + communication.getLongCounter(CommunicationTool.RECORD_SPEED));
    }

    @Test
    @DisplayName("reader 抛异常：taskGroup 失败并抛出 PLUGIN_RUNTIME_ERROR")
    public void testReaderFailure() {
        readerShouldFail = true;
        TaskGroupContainer container = new TaskGroupContainer(taskGroupConfig(null));

        DataXException e = assertThrows(DataXException.class, container::start);
        assertEquals(FrameworkErrorCode.PLUGIN_RUNTIME_ERROR, e.getErrorCode());
        assertEquals(State.FAILED, LocalTGCommunicationManager.getTaskGroupCommunication(RUN_SCOPE, 0).getState());
    }

    @Test
    @DisplayName("writer 抛异常且不支持 failover：直接失败")
    public void testWriterFailureWithoutFailOver() {
        writerFailTimes = 1;
        writerSupportFailOver = false;
        TaskGroupContainer container = new TaskGroupContainer(taskGroupConfig(null));

        DataXException e = assertThrows(DataXException.class, container::start);
        assertEquals(FrameworkErrorCode.PLUGIN_RUNTIME_ERROR, e.getErrorCode());
        // 不支持 failover 时不会重试
        assertEquals(1, WRITER_INIT_TIMES.get());
    }

    @Test
    @DisplayName("writer 支持 failover：首次失败后重试并最终成功")
    public void testWriterFailOverRetry() {
        writerFailTimes = 1;
        writerSupportFailOver = true;
        TaskGroupContainer container = new TaskGroupContainer(taskGroupConfig(null));

        container.start();

        assertEquals(2, WRITER_INIT_TIMES.get(), "writer 应被重试一次");
        assertEquals(State.SUCCEEDED, LocalTGCommunicationManager.getTaskGroupCommunication(RUN_SCOPE, 0).getState());
    }

    @Test
    @DisplayName("writer 成功后 reader 再失败：报出真实失败原因，不抛空指针")
    public void testFailureAfterWriterSucceeded() {
        // taskId=0 的 reader 正常读完（writer 随即成功），随后在 post 阶段抛异常；
        // 容器上一轮已按 SUCCEEDED 把该 task 的执行器从 runTasks 里摘掉，
        // 下一轮再看到 FAILED 时就找不到执行器了。
        readerShouldFailInPost = true;
        TaskGroupContainer container = new TaskGroupContainer(twoTaskGroupConfig());

        DataXException e = assertThrows(DataXException.class, container::start);
        assertEquals(FrameworkErrorCode.PLUGIN_RUNTIME_ERROR, e.getErrorCode());
        assertTrue(e.getMessage().contains("fake reader post failure"),
                "应报出 reader 的真实失败原因，实际为：" + e.getMessage());
        assertFalse(e.getMessage().contains("NullPointerException"),
                "不应因执行器为空而抛空指针，实际为：" + e.getMessage());
        assertEquals(State.FAILED, LocalTGCommunicationManager.getTaskGroupCommunication(RUN_SCOPE, 0).getState());
    }

    @Test
    @DisplayName("没有任何 task 时 taskGroup 立即正常结束")
    public void testEmptyTaskGroup() {
        Configuration configuration = Configuration.from("{\n" +
                "  \"core\": {\n" +
                "    \"container\": {\"job\": {\"id\": 1, \"runScope\": \"" + RUN_SCOPE + "\"}," +
                " \"taskGroup\": {\"id\": 0, \"channel\": 1,\n" +
                "      \"sleepInterval\": 5, \"reportInterval\": 20}},\n" +
                "    \"transport\": {\"channel\": {\"class\": " +
                "\"com.alibaba.datax.core.transport.channel.memory.MemoryChannel\",\n" +
                "      \"capacity\": 16, \"byteCapacity\": 1048576},\n" +
                "      \"exchanger\": {\"bufferSize\": 4}},\n" +
                "    \"statistics\": {\"collector\": {\"plugin\": {\"taskClass\": " +
                "\"com.alibaba.datax.core.statistics.plugin.task.StdoutPluginCollector\"}}}\n" +
                "  },\n" +
                "  \"job\": {\"content\": []}}");

        TaskGroupContainer container = new TaskGroupContainer(configuration);
        container.start();
        assertEquals(0, WRITER_RECORDS.get());
        assertEquals(0, WRITER_INIT_TIMES.get());
    }

    /**
     * 内存版 reader：产生 3 条记录，可选择是否抛异常，不依赖任何真实插件 jar。
     * <p>
     * 失败前先短暂等待，是为了让用例落在"taskGroup 循环检测到 FAILED"这条路径上
     * （{@code Framework-13} / PLUGIN_RUNTIME_ERROR）。如果不等待，reader 线程可能在
     * {@code TaskExecutor.doStart()} 的存活检查前就结束，框架会改走
     * "启动即发现失败"的分支并抛 {@code Framework-02} / RUNTIME_ERROR，
     * 造成用例结果依赖调度时序。
     */
    public static class FakeReaderTask extends Reader.Task {
        @Override
        public void init() {
            // 内存版插件，无需初始化
        }

        @Override
        public void startRead(RecordSender recordSender) {
            if (getTaskId() == KEEP_ALIVE_TASK_ID) {
                // 空转：把 taskGroup 拖住，让另一个 task 的失败能在容器存活期间被观察到
                sleep(KEEP_ALIVE_MILLIS);
            }
            for (int i = 0; i < 3; i++) {
                Record record = recordSender.createRecord();
                record.addColumn(new StringColumn("value-" + i));
                recordSender.sendToWriter(record);
            }
            if (readerShouldFail) {
                sleep(300L);
                throw new IllegalStateException("fake reader failure");
            }
        }

        @Override
        public void post() {
            if (readerShouldFailInPost) {
                // writer 此时已经成功，reader 再失败：通信状态会从 SUCCEEDED 变成 FAILED
                sleep(POST_FAIL_DELAY_MILLIS);
                throw new IllegalStateException("fake reader post failure");
            }
        }

        @Override
        public void destroy() {
            // 内存版插件，无需释放资源
        }

        private static void sleep(long millis) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * 内存版 writer：消费记录并计数，可配置失败次数与是否支持 failover。
     */
    public static class FakeWriterTask extends Writer.Task {
        @Override
        public void init() {
            // 内存版插件，无需初始化
        }

        @Override
        public void startWrite(RecordReceiver lineReceiver) {
            int initTimes = WRITER_INIT_TIMES.incrementAndGet();
            if (initTimes <= writerFailTimes) {
                // 与 FakeReaderTask 同理：失败前先短暂等待，是为了让用例落在
                // "taskGroup 循环检测到 FAILED" 这条路径上（Framework-13）。
                // 不等待的话，writer 线程可能在 TaskExecutor.doStart() 的存活检查前
                // 就结束，框架会改走 "启动即发现失败" 的分支并抛 Framework-02，
                // 用例结果就依赖调度时序（CI 高负载下会偶发失败）。
                try {
                    Thread.sleep(300L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new IllegalStateException("fake writer failure, attempt " + initTimes);
            }
            Record record;
            while ((record = lineReceiver.getFromReader()) != null) {
                WRITER_RECORDS.incrementAndGet();
            }
        }

        @Override
        public boolean supportFailOver() {
            return writerSupportFailOver;
        }

        @Override
        public void destroy() {
            // 内存版插件，无需释放资源
        }
    }
}
