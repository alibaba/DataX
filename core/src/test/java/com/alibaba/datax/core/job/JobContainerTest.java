package com.alibaba.datax.core.job;

import com.alibaba.datax.common.constant.PluginType;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.util.container.CoreConstant;
import com.alibaba.datax.core.util.container.LoadUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;

/**
 * JobContainer 是作业级容器。这里用 dryRun（预检查）模式 + mockStatic 隔离插件 jar，
 * 验证插件生命周期调用顺序、dryRun 参数注入以及限速配置的校验逻辑，
 * 完整的 schedule 流程由 TaskGroupContainerTest 覆盖。
 */
public class JobContainerTest {

    private static final String DRY_RUN_JOB = "{\n" +
            "  \"job\": {\n" +
            "    \"setting\": {\"speed\": {\"channel\": %s}, \"dryRun\": %s},\n" +
            "    \"content\": [{\n" +
            "      \"reader\": {\"name\": \"fakeReader\", \"parameter\": {\"k\": \"v\"}},\n" +
            "      \"writer\": {\"name\": \"fakeWriter\", \"parameter\": {\"k\": \"v\"}}\n" +
            "    }]\n" +
            "  }\n" +
            "}";

    private MockedStatic<LoadUtil> loadUtilMock;
    private Reader.Job jobReader;
    private Writer.Job jobWriter;

    @BeforeEach
    public void setUp() {
        jobReader = mock(Reader.Job.class);
        jobWriter = mock(Writer.Job.class);

        loadUtilMock = mockStatic(LoadUtil.class);
        loadUtilMock.when(() -> LoadUtil.getJarLoader(any(PluginType.class), anyString()))
                .thenReturn(null);
        loadUtilMock.when(() -> LoadUtil.loadJobPlugin(eq(PluginType.READER), anyString()))
                .thenReturn(jobReader);
        loadUtilMock.when(() -> LoadUtil.loadJobPlugin(eq(PluginType.WRITER), anyString()))
                .thenReturn(jobWriter);
    }

    @AfterEach
    public void tearDown() {
        loadUtilMock.close();
    }

    @Test
    @DisplayName("dryRun 模式下只做预检查：reader/writer 的 preCheck 都会被调用")
    public void testDryRunPreCheck() {
        Configuration configuration = Configuration.from(String.format(DRY_RUN_JOB, "1", "true"));
        JobContainer container = new JobContainer(configuration);

        container.start();

        verify(jobReader).preCheck();
        verify(jobWriter).preCheck();
        // jobId 缺省时框架会补 0
        assertEquals(Long.valueOf(0L), configuration.getLong(CoreConstant.DATAX_CORE_CONTAINER_JOB_ID));
    }

    @Test
    @DisplayName("dryRun 参数会注入到 reader/writer 的 plugin 配置中")
    public void testDryRunFlagInjected() {
        Configuration configuration = Configuration.from(String.format(DRY_RUN_JOB, "1", "true"));
        JobContainer container = new JobContainer(configuration);

        container.start();

        verify(jobReader).setPluginJobConf(any(Configuration.class));
        verify(jobWriter).setPluginJobConf(any(Configuration.class));
        verify(jobWriter).setPeerPluginName(eq("fakeReader"));

        Configuration readerConf = configuration.getConfiguration(
                CoreConstant.DATAX_JOB_CONTENT_READER_PARAMETER);
        Configuration writerConf = configuration.getConfiguration(
                CoreConstant.DATAX_JOB_CONTENT_WRITER_PARAMETER);
        assertNotNull(readerConf);
        assertNotNull(writerConf);
        assertEquals(Boolean.TRUE, readerConf.getBool("dryRun"));
        assertEquals(Boolean.TRUE, writerConf.getBool("dryRun"));
    }

    @Test
    @DisplayName("没有配置 speed 时默认 1 通道，预检查通过（不再报 CONFIG_ERROR）")
    public void testMissingSpeedConfiguration() {
        Configuration configuration = Configuration.from("{\n" +
                "  \"job\": {\n" +
                "    \"setting\": {\"dryRun\": true},\n" +
                "    \"content\": [{\n" +
                "      \"reader\": {\"name\": \"fakeReader\", \"parameter\": {}},\n" +
                "      \"writer\": {\"name\": \"fakeWriter\", \"parameter\": {}}\n" +
                "    }]\n" +
                "  }\n" +
                "}");
        JobContainer container = new JobContainer(configuration);
        container.start();
        assertEquals(1, readPrivateInt(container, "needChannelNumber"));
    }

    @Test
    @DisplayName("只配 job 总字节限速（无需 core 单通道键）不再报错，默认 1 通道")
    public void testJobByteSpeedWithoutCoreKey() {
        Configuration configuration = Configuration.from("{\n" +
                "  \"job\": {\n" +
                "    \"setting\": {\"speed\": {\"byte\": 1048576}, \"dryRun\": true},\n" +
                "    \"content\": [{\n" +
                "      \"reader\": {\"name\": \"fakeReader\", \"parameter\": {}},\n" +
                "      \"writer\": {\"name\": \"fakeWriter\", \"parameter\": {}}\n" +
                "    }]\n" +
                "  }\n" +
                "}");
        JobContainer container = new JobContainer(configuration);
        container.start();
        assertEquals(1, readPrivateInt(container, "needChannelNumber"));
    }

    @Test
    @DisplayName("只配 job 总 tps 限速（无需 core 单通道键）不再报错，默认 1 通道")
    public void testJobRecordSpeedWithoutCoreKey() {
        Configuration configuration = Configuration.from("{\n" +
                "  \"job\": {\n" +
                "    \"setting\": {\"speed\": {\"record\": 10000}, \"dryRun\": true},\n" +
                "    \"content\": [{\n" +
                "      \"reader\": {\"name\": \"fakeReader\", \"parameter\": {}},\n" +
                "      \"writer\": {\"name\": \"fakeWriter\", \"parameter\": {}}\n" +
                "    }]\n" +
                "  }\n" +
                "}");
        JobContainer container = new JobContainer(configuration);
        container.start();
        assertEquals(1, readPrivateInt(container, "needChannelNumber"));
    }

    @Test
    @DisplayName("构造函数不接受 null 配置")
    public void testNullConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new JobContainer(null));
    }

    @Test
    @DisplayName("speed.channel 决定通道数")
    public void testChannelNumberFromSpeed() {
        Configuration configuration = Configuration.from(String.format(DRY_RUN_JOB, "4", "true"));
        JobContainer container = new JobContainer(configuration);
        container.start();

        // dryRun 下 preCheck 会完成 adjustChannelNumber，needChannelNumber 应为配置的 4
        assertEquals(4, readPrivateInt(container, "needChannelNumber"));
    }

    @Test
    @DisplayName("byte 总限速，缺省 channel 默认 1 通道")
    public void testByteSpeedDefaultChannel() {
        Configuration configuration = Configuration.from("{\n" +
                "  \"job\": {\n" +
                "    \"setting\": {\"speed\": {\"byte\": 65536}, \"dryRun\": true},\n" +
                "    \"content\": [{\n" +
                "      \"reader\": {\"name\": \"fakeReader\", \"parameter\": {}},\n" +
                "      \"writer\": {\"name\": \"fakeWriter\", \"parameter\": {}}\n" +
                "    }]\n" +
                "  }\n" +
                "}");
        JobContainer container = new JobContainer(configuration);
        container.start();
        assertEquals(1, readPrivateInt(container, "needChannelNumber"));
    }

    @Test
    @DisplayName("byte 总限速 + channel=4 → 4 通道")
    public void testByteSpeedWithChannel() {
        Configuration configuration = Configuration.from("{\n" +
                "  \"job\": {\n" +
                "    \"setting\": {\"speed\": {\"byte\": 65536, \"channel\": 4}, \"dryRun\": true},\n" +
                "    \"content\": [{\n" +
                "      \"reader\": {\"name\": \"fakeReader\", \"parameter\": {}},\n" +
                "      \"writer\": {\"name\": \"fakeWriter\", \"parameter\": {}}\n" +
                "    }]\n" +
                "  }\n" +
                "}");
        JobContainer container = new JobContainer(configuration);
        container.start();
        assertEquals(4, readPrivateInt(container, "needChannelNumber"));
    }

    private static int readPrivateInt(Object target, String fieldName) {
        try {
            java.lang.reflect.Field field = target.getClass().getDeclaredField(fieldName);
            field.setAccessible(true);
            return field.getInt(target);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}