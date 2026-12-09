package com.alibaba.datax.core.util;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.util.container.CoreConstant;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * ConfigParser.parse 的插件注册范围：job.content 为多元素（多任务串行）时，
 * 每个 content 的 reader/writer 插件都必须被注册，而不是只注册 content[0] 的。
 */
public class ConfigParserTest {

    @TempDir
    Path tempHome;

    private String oldHome;
    private String oldConfPath;
    private String oldReaderHome;
    private String oldWriterHome;

    @BeforeEach
    public void setUp() throws IOException {
        oldHome = CoreConstant.DATAX_HOME;
        oldConfPath = CoreConstant.DATAX_CONF_PATH;
        oldReaderHome = CoreConstant.DATAX_PLUGIN_READER_HOME;
        oldWriterHome = CoreConstant.DATAX_PLUGIN_WRITER_HOME;

        CoreConstant.DATAX_HOME = tempHome.toString();
        CoreConstant.DATAX_CONF_PATH = tempHome.resolve("conf/core.json").toString();
        CoreConstant.DATAX_PLUGIN_READER_HOME = tempHome.resolve("plugin/reader").toString();
        CoreConstant.DATAX_PLUGIN_WRITER_HOME = tempHome.resolve("plugin/writer").toString();

        write("conf/core.json", "{}");
        // parseOnePluginConfig 只读 plugin.json 的 name/class/path，不需要真实插件类
        writePlugin("reader", "readerA");
        writePlugin("reader", "readerB");
        writePlugin("writer", "writerA");
        writePlugin("writer", "writerB");
    }

    @AfterEach
    public void tearDown() {
        CoreConstant.DATAX_HOME = oldHome;
        CoreConstant.DATAX_CONF_PATH = oldConfPath;
        CoreConstant.DATAX_PLUGIN_READER_HOME = oldReaderHome;
        CoreConstant.DATAX_PLUGIN_WRITER_HOME = oldWriterHome;
    }

    @Test
    @DisplayName("多 content：所有 content 的 reader/writer 插件都被注册")
    public void testMultiContentRegistersAllPlugins() throws IOException {
        Path job = write("job.json", "{\n" +
                "  \"job\": {\n" +
                "    \"setting\": {\"speed\": {\"channel\": 1}},\n" +
                "    \"content\": [\n" +
                "      {\"reader\": {\"name\": \"readerA\", \"parameter\": {}},\n" +
                "       \"writer\": {\"name\": \"writerA\", \"parameter\": {}}},\n" +
                "      {\"reader\": {\"name\": \"readerB\", \"parameter\": {}},\n" +
                "       \"writer\": {\"name\": \"writerB\", \"parameter\": {}}}\n" +
                "    ]}}");

        Configuration configuration = ConfigParser.parse(job.toString());

        assertNotNull(configuration.getConfiguration("plugin.reader.readerA"));
        assertNotNull(configuration.getConfiguration("plugin.writer.writerA"));
        assertNotNull(configuration.getConfiguration("plugin.reader.readerB"),
                "第二个 content 的 reader 插件必须被注册");
        assertNotNull(configuration.getConfiguration("plugin.writer.writerB"),
                "第二个 content 的 writer 插件必须被注册");
    }

    @Test
    @DisplayName("单 content：保持只注册用到的插件")
    public void testSingleContentRegistersOnlyUsedPlugins() throws IOException {
        Path job = write("job.json", "{\n" +
                "  \"job\": {\n" +
                "    \"setting\": {\"speed\": {\"channel\": 1}},\n" +
                "    \"content\": [\n" +
                "      {\"reader\": {\"name\": \"readerA\", \"parameter\": {}},\n" +
                "       \"writer\": {\"name\": \"writerA\", \"parameter\": {}}}\n" +
                "    ]}}");

        Configuration configuration = ConfigParser.parse(job.toString());

        assertNotNull(configuration.getConfiguration("plugin.reader.readerA"));
        assertNotNull(configuration.getConfiguration("plugin.writer.writerA"));
        assertNull(configuration.getConfiguration("plugin.reader.readerB"),
                "未用到的插件不应被注册");
        assertNull(configuration.getConfiguration("plugin.writer.writerB"));
    }

    private void writePlugin(String type, String name) throws IOException {
        write("plugin/" + type + "/" + name + "/plugin.json",
                "{\"name\": \"" + name + "\", \"class\": \"com.example.Fake\", \"path\": \"\"}");
    }

    private Path write(String relative, String content) throws IOException {
        Path path = tempHome.resolve(relative);
        Files.createDirectories(path.getParent());
        Files.write(path, content.getBytes(StandardCharsets.UTF_8));
        return path;
    }
}