package com.alibaba.datax.core;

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
import com.alibaba.datax.core.util.FrameworkErrorCode;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Engine 对 job.content 数组的多任务支持（路线 A：每个 content 一对独立 reader->writer，
 * 同一 JVM 内按数组顺序串行运行，各自独享一个 JobContainer）。
 *
 * <p>不用 mockStatic：Mockito 的静态 mock 只对当前线程生效，而 standalone 调度器
 * 会在独立线程池里跑 TaskGroupContainer。这里走真实的 LoadUtil 插件注册机制，
 * 把内存版假插件（{@link FakeReader}/{@link FakeWriter}）注册进配置的 plugin 段，
 * path 指向一个空临时目录，类由 JarLoader 的父加载器（测试 classpath）提供。
 * 以 reader/writer parameter 里的 marker 区分每个 content 是否真正被执行。
 */
public class EngineMultiJobTest {

    /** reader Job 插件 init 到的 marker，按调用顺序记录（验证串行与顺序） */
    private static final List<String> READER_JOB_INIT = new CopyOnWriteArrayList<>();
    /** writer Job 插件 init 到的 marker，按调用顺序记录 */
    private static final List<String> WRITER_JOB_INIT = new CopyOnWriteArrayList<>();
    /** dryRun 预检查到的 reader/writer marker */
    private static final List<String> READER_PRECHECK = new CopyOnWriteArrayList<>();
    private static final List<String> WRITER_PRECHECK = new CopyOnWriteArrayList<>();
    /** writer Task 实际消费到的记录（每条记录的值就是所属 content 的 marker） */
    private static final List<String> WRITER_RECORDS = new CopyOnWriteArrayList<>();
    /** reader Job init 时读到的插件注册名:marker，验证每个 content 用的是自己的插件名 */
    private static final List<String> LOADED_JOB_PLUGINS = new CopyOnWriteArrayList<>();
    /** 指定 marker 的 reader Job 在 init 时抛异常，模拟某个 content 失败 */
    private static volatile String failReaderInitMarker = null;

    private static final String TG_RUN_SCOPE = "engine-multijob-test-taskgroup";

    /** 假插件的"path"：只需是存在的目录，类实际由测试 classpath 提供 */
    private static Path pluginDir;

    @BeforeAll
    public static void createPluginDir() throws IOException {
        pluginDir = Files.createTempDirectory("datax-multijob-plugin");
    }

    @AfterAll
    public static void deletePluginDir() throws IOException {
        Files.deleteIfExists(pluginDir);
    }

    @BeforeEach
    public void setUp() {
        READER_JOB_INIT.clear();
        WRITER_JOB_INIT.clear();
        READER_PRECHECK.clear();
        WRITER_PRECHECK.clear();
        WRITER_RECORDS.clear();
        LOADED_JOB_PLUGINS.clear();
        failReaderInitMarker = null;
    }

    @Test
    @DisplayName("两个 content 都会被执行：各自 init/split，记录按数组顺序串行流转")
    public void testMultiContentRunsAllSequentially() {
        Configuration configuration = jobConfig(
                "[" + content("A") + "," + content("B") + "]", "");

        new Engine().start(configuration);

        assertEquals(Arrays.asList("A", "B"), READER_JOB_INIT, "两个 content 的 reader 都应按顺序 init");
        assertEquals(Arrays.asList("A", "B"), WRITER_JOB_INIT, "两个 content 的 writer 都应按顺序 init");
        assertEquals(Arrays.asList("A", "A", "B", "B"), WRITER_RECORDS,
                "每个 content 的 2 条记录都应流转到 writer，且先跑完第一个再跑第二个");
    }

    @Test
    @DisplayName("每个 content 使用自己的 reader/writer 插件名，而不是总用 content[0] 的")
    public void testEachContentUsesOwnPluginNames() {
        String contentA = "{\"reader\": {\"name\": \"fakeReaderA\", \"parameter\": {\"marker\": \"A\"}},"
                + " \"writer\": {\"name\": \"fakeWriterA\", \"parameter\": {\"marker\": \"A\"}}}";
        String contentB = "{\"reader\": {\"name\": \"fakeReaderB\", \"parameter\": {\"marker\": \"B\"}},"
                + " \"writer\": {\"name\": \"fakeWriterB\", \"parameter\": {\"marker\": \"B\"}}}";
        Configuration configuration = jobConfig("[" + contentA + "," + contentB + "]", "");

        new Engine().start(configuration);

        assertEquals(Arrays.asList("fakeReaderA:A", "fakeReaderB:B"), LOADED_JOB_PLUGINS);
        assertEquals(Arrays.asList("A", "A", "B", "B"), WRITER_RECORDS);
    }

    @Test
    @DisplayName("单 content 保持原有行为")
    public void testSingleContentUnchanged() {
        Configuration configuration = jobConfig("[" + content("A") + "]", "");

        new Engine().start(configuration);

        assertEquals(Arrays.asList("A"), READER_JOB_INIT);
        assertEquals(Arrays.asList("A", "A"), WRITER_RECORDS);
    }

    @Test
    @DisplayName("缺省 fail-fast：第一个 content 失败即终止，后续 content 不再 init")
    public void testFailFastByDefault() {
        failReaderInitMarker = "A";
        Configuration configuration = jobConfig(
                "[" + content("A") + "," + content("B") + "]", "");

        DataXException e = assertThrows(DataXException.class,
                () -> new Engine().start(configuration));

        assertEquals(FrameworkErrorCode.RUNTIME_ERROR, e.getErrorCode());
        assertEquals(Arrays.asList("A"), READER_JOB_INIT, "第二个 content 不应被 init");
        assertEquals(Arrays.asList("fakeReader:A"), LOADED_JOB_PLUGINS,
                "失败发生在 reader init，writer 与第二个 content 的插件都不应加载");
        assertTrue(WRITER_RECORDS.isEmpty());
    }

    @Test
    @DisplayName("continueOnError=true：失败的 content 跳过，后续继续跑，最后汇总报错")
    public void testContinueOnError() {
        failReaderInitMarker = "A";
        Configuration configuration = jobConfig(
                "[" + content("A") + "," + content("B") + "]",
                ", \"multiJobContinueOnError\": true");

        DataXException e = assertThrows(DataXException.class,
                () -> new Engine().start(configuration));

        assertEquals(FrameworkErrorCode.RUNTIME_ERROR, e.getErrorCode());
        assertEquals(Arrays.asList("A", "B"), READER_JOB_INIT, "失败后第二个 content 仍应执行");
        assertEquals(Arrays.asList("B", "B"), WRITER_RECORDS, "第二个 content 的记录应正常流转");
    }

    @Test
    @DisplayName("dryRun 多 content：每个 content 的 reader/writer 都做预检查，不真正跑任务")
    public void testDryRunMultiContent() {
        Configuration configuration = jobConfig(
                "[" + content("A") + "," + content("B") + "]", ", \"dryRun\": true");

        new Engine().start(configuration);

        assertEquals(Arrays.asList("A", "B"), READER_PRECHECK);
        assertEquals(Arrays.asList("A", "B"), WRITER_PRECHECK);
        assertTrue(READER_JOB_INIT.isEmpty(), "dryRun 不应走正常 init");
        assertTrue(WRITER_RECORDS.isEmpty(), "dryRun 不应真正同步数据");
    }

    @Test
    @DisplayName("job.content 为空数组：明确报配置错误，而不是静默成功")
    public void testEmptyContentRejected() {
        Configuration configuration = jobConfig("[]", "");

        DataXException e = assertThrows(DataXException.class,
                () -> new Engine().start(configuration));
        assertEquals(FrameworkErrorCode.CONFIG_ERROR, e.getErrorCode());
    }

    @Test
    @DisplayName("缺少 job.content：明确报配置错误")
    public void testMissingContentRejected() {
        Configuration configuration = Configuration.from("{\n" +
                "  \"core\": {\"container\": {\"job\": {\"id\": 0}}},\n" +
                "  \"job\": {\"setting\": {\"speed\": {\"channel\": 1}}}}");

        DataXException e = assertThrows(DataXException.class,
                () -> new Engine().start(configuration));
        assertEquals(FrameworkErrorCode.CONFIG_ERROR, e.getErrorCode());
    }

    @Test
    @DisplayName("taskGroup 模式不受多 content 逻辑影响：content 仍是 task 列表")
    public void testTaskGroupModeUnchanged() {
        LocalTGCommunicationManager.registerTaskGroupCommunication(TG_RUN_SCOPE, 0, new Communication());
        Configuration configuration = Configuration.from("{\n" +
                "  \"core\": {\n" +
                "    \"container\": {\"model\": \"taskGroup\",\n" +
                "      \"job\": {\"id\": 1, \"runScope\": \"" + TG_RUN_SCOPE + "\"},\n" +
                "      \"taskGroup\": {\"id\": 0, \"channel\": 1, \"sleepInterval\": 5, \"reportInterval\": 20}},\n" +
                "    \"transport\": {\"channel\": {\"class\": " +
                "\"com.alibaba.datax.core.transport.channel.memory.MemoryChannel\",\n" +
                "      \"capacity\": 16, \"byteCapacity\": 1048576},\n" +
                "      \"exchanger\": {\"bufferSize\": 4}},\n" +
                "    \"statistics\": {\"collector\": {\"plugin\": {\"taskClass\": " +
                "\"com.alibaba.datax.core.statistics.plugin.task.StdoutPluginCollector\"}}}\n" +
                "  },\n" +
                pluginRegistry() + ",\n" +
                "  \"job\": {\"content\": [{\"taskId\": 0,\n" +
                "    \"reader\": {\"name\": \"fakeReader\", \"parameter\": {\"marker\": \"T\"}},\n" +
                "    \"writer\": {\"name\": \"fakeWriter\", \"parameter\": {\"marker\": \"T\"}}}]}}");

        new Engine().start(configuration);

        // taskGroup 模式不做 job 级 init/split，直接跑 task
        assertTrue(READER_JOB_INIT.isEmpty());
        assertEquals(Arrays.asList("T", "T"), WRITER_RECORDS);
    }

    /** 一对 reader/writer 的 content 配置，parameter.marker 用于追踪归属 */
    private static String content(String marker) {
        return "{\"reader\": {\"name\": \"fakeReader\", \"parameter\": {\"marker\": \"" + marker + "\"}},"
                + " \"writer\": {\"name\": \"fakeWriter\", \"parameter\": {\"marker\": \"" + marker + "\"}}}";
    }

    /**
     * 插件注册段：fakeReader/fakeWriter 及其 A/B 变体都指向内存假插件类。
     * class 是外部类二进制名，LoadUtil 会自动拼接 $Job/$Task 内部类。
     */
    private static String pluginRegistry() {
        String readerClass = FakeReader.class.getName();
        String writerClass = FakeWriter.class.getName();
        String path = pluginDir.toAbsolutePath().toString();
        return "\"plugin\": {\n" +
                "    \"reader\": {\n" +
                "      \"fakeReader\": {\"name\": \"fakeReader\", \"class\": \"" + readerClass + "\", \"path\": \"" + path + "\"},\n" +
                "      \"fakeReaderA\": {\"name\": \"fakeReaderA\", \"class\": \"" + readerClass + "\", \"path\": \"" + path + "\"},\n" +
                "      \"fakeReaderB\": {\"name\": \"fakeReaderB\", \"class\": \"" + readerClass + "\", \"path\": \"" + path + "\"}},\n" +
                "    \"writer\": {\n" +
                "      \"fakeWriter\": {\"name\": \"fakeWriter\", \"class\": \"" + writerClass + "\", \"path\": \"" + path + "\"},\n" +
                "      \"fakeWriterA\": {\"name\": \"fakeWriterA\", \"class\": \"" + writerClass + "\", \"path\": \"" + path + "\"},\n" +
                "      \"fakeWriterB\": {\"name\": \"fakeWriterB\", \"class\": \"" + writerClass + "\", \"path\": \"" + path + "\"}}\n" +
                "  }";
    }

    /** job 模式配置：core 部分与 TaskGroupContainerTest 一致，够 MemoryChannel 真实跑起来 */
    private static Configuration jobConfig(String contentsJson, String extraJobSetting) {
        return Configuration.from("{\n" +
                "  \"core\": {\n" +
                "    \"container\": {\"job\": {\"id\": 0, \"sleepInterval\": 5, \"reportInterval\": 20},\n" +
                "      \"taskGroup\": {\"sleepInterval\": 5, \"reportInterval\": 20}},\n" +
                "    \"transport\": {\"channel\": {\"class\": " +
                "\"com.alibaba.datax.core.transport.channel.memory.MemoryChannel\",\n" +
                "      \"capacity\": 16, \"byteCapacity\": 1048576},\n" +
                "      \"exchanger\": {\"bufferSize\": 4}},\n" +
                "    \"statistics\": {\"collector\": {\"plugin\": {\"taskClass\": " +
                "\"com.alibaba.datax.core.statistics.plugin.task.StdoutPluginCollector\"}}}\n" +
                "  },\n" +
                pluginRegistry() + ",\n" +
                "  \"job\": {\"setting\": {\"speed\": {\"channel\": 1}" + extraJobSetting + "},\n" +
                "    \"content\": " + contentsJson + "}}");
    }

    /** 内存版 reader 插件：Job init 记录 marker（可配置失败），split 出 1 个带 marker 的 task */
    public static class FakeReader extends Reader {
        public static class Job extends Reader.Job {
            private String marker;

            @Override
            public void init() {
                marker = getPluginJobConf().getString("marker");
                READER_JOB_INIT.add(marker);
                LOADED_JOB_PLUGINS.add(getPluginName() + ":" + marker);
                if (marker.equals(failReaderInitMarker)) {
                    throw new IllegalStateException("fake reader init failure: " + marker);
                }
            }

            @Override
            public void prepare() {
            }

            @Override
            public List<Configuration> split(int adviceNumber) {
                return Collections.singletonList(
                        Configuration.from("{\"marker\": \"" + marker + "\"}"));
            }

            @Override
            public void post() {
            }

            @Override
            public void destroy() {
            }

            @Override
            public void preCheck() {
                READER_PRECHECK.add(getPluginJobConf().getString("marker"));
            }
        }

        public static class Task extends Reader.Task {
            @Override
            public void init() {
            }

            @Override
            public void startRead(RecordSender recordSender) {
                String marker = getPluginJobConf().getString("marker");
                for (int i = 0; i < 2; i++) {
                    Record record = recordSender.createRecord();
                    record.addColumn(new StringColumn(marker));
                    recordSender.sendToWriter(record);
                }
            }

            @Override
            public void post() {
            }

            @Override
            public void destroy() {
            }
        }
    }

    /** 内存版 writer 插件：Job init 记录 marker，split 出与 reader 等量的带 marker 的 task */
    public static class FakeWriter extends Writer {
        public static class Job extends Writer.Job {
            private String marker;

            @Override
            public void init() {
                marker = getPluginJobConf().getString("marker");
                WRITER_JOB_INIT.add(marker);
            }

            @Override
            public void prepare() {
            }

            @Override
            public List<Configuration> split(int mandatoryNumber) {
                List<Configuration> configs = new ArrayList<>();
                for (int i = 0; i < mandatoryNumber; i++) {
                    configs.add(Configuration.from("{\"marker\": \"" + marker + "\"}"));
                }
                return configs;
            }

            @Override
            public void post() {
            }

            @Override
            public void destroy() {
            }

            @Override
            public void preCheck() {
                WRITER_PRECHECK.add(getPluginJobConf().getString("marker"));
            }
        }

        public static class Task extends Writer.Task {
            @Override
            public void init() {
            }

            @Override
            public void startWrite(RecordReceiver lineReceiver) {
                Record record;
                while ((record = lineReceiver.getFromReader()) != null) {
                    WRITER_RECORDS.add(record.getColumn(0).asString());
                }
            }

            @Override
            public void post() {
            }

            @Override
            public void destroy() {
            }
        }
    }
}