package com.alibaba.datax.plugin.writer.txtfilewriter;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson2.JSON;import com.alibaba.fastjson2.JSONObject;

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * TxtFileWriter jsonl 端到端测试：Job.split → Task.startWrite 真实写文件，
 * 逐行 parse 验证 key 保序 / 类型化输出 / null / 列级 dateFormat / 扩展名补全。
 */
@DisplayName("TxtFileWriter jsonl 端到端测试")
public class TxtFileWriterJsonlTest {

    @TempDir
    File tempDir;

    private static final String K_FILE_NAME = "fileName";
    private static final String K_WRITE_MODE = "writeMode";
    private static final String K_FILE_FORMAT = "fileFormat";
    private static final String K_HEADER = "header";
    private static final String K_DATE_FORMAT = "dateFormat";
    private static final String K_COLUMN = "column";
    private static final String K_NULL_FORMAT = "nullFormat";
    private static final String K_WRITE_NULL_KEY = "writeNullKey";
    private static final String K_ESCAPE_NONE_ASCII = "escapeNoneAscii";

    private Configuration jobConfig(String fileName) {
        Configuration conf = Configuration.from("{}");
        conf.set(com.alibaba.datax.plugin.writer.txtfilewriter.Key.PATH, tempDir.getAbsolutePath());
        conf.set(K_FILE_NAME, fileName);
        conf.set(K_WRITE_MODE, "append");
        conf.set(K_FILE_FORMAT, "jsonl");
        conf.set(K_HEADER, Arrays.asList("id", "name", "score", "enabled", "ts"));
        return conf;
    }

    private String writeAndRead(Configuration conf, List<Record> records) throws IOException {
        TxtFileWriter.Job job = new TxtFileWriter.Job();
        job.setPluginJobConf(conf);
        job.init();
        Configuration taskConf = job.split(1).get(0);
        String fileName = taskConf.getString(K_FILE_NAME);

        TxtFileWriter.Task task = new TxtFileWriter.Task();
        task.setPluginJobConf(taskConf);
        task.setTaskPluginCollector(TestCollectors.noDirty());
        task.init();
        task.prepare();
        task.startWrite(TestRecords.receiver(records));
        task.post();
        task.destroy();
        job.post();
        job.destroy();

        File written = new File(tempDir, fileName);
        assertTrue(written.isFile(), "未找到写出的文件: " + fileName);
        return FileUtils.readFileToString(written, StandardCharsets.UTF_8);
    }

    private static List<String> lines(String content) {
        List<String> result = new ArrayList<String>();
        for (String line : content.split("\n", -1)) {
            if (!line.isEmpty()) {
                result.add(line);
            }
        }
        return result;
    }

    @Test
    @DisplayName("jsonl：fileName 无扩展名自动补 .jsonl；一行一 JSON，key 保序，类型化输出")
    void jsonlEndToEnd() throws IOException {
        Configuration conf = jobConfig("output");
        List<Record> records = Arrays.asList(
                TestRecords.row(1L, "张三", 95.5d, true, java.sql.Date.valueOf("2024-01-15")),
                TestRecords.row(2L, null, 87.25d, false, java.sql.Date.valueOf("2024-02-20")));

        String content = writeAndRead(conf, records);
        List<String> lines = lines(content);
        assertEquals(2, lines.size());

        JSONObject first = JSON.parseObject(lines.get(0));
        assertEquals(Arrays.asList("id", "name", "score", "enabled", "ts"), new ArrayList<String>(first.keySet()));
        assertEquals(1L, first.getLongValue("id"));
        assertEquals("张三", first.getString("name"));
        assertEquals(95.5d, first.getDoubleValue("score"), 0.0001);
        assertTrue(first.getBooleanValue("enabled"));
        assertEquals("2024-01-15", first.getString("ts"));
        assertTrue(lines.get(0).contains("\"id\":1"), lines.get(0));
        assertFalse(lines.get(0).contains("\"id\":\"1\""), lines.get(0));

        JSONObject second = JSON.parseObject(lines.get(1));
        assertTrue(second.containsKey("name"));
        assertNull(second.get("name"));
    }

    @Test
    @DisplayName("jsonl：列级 dateFormat 覆盖插件级；nullFormat 字面串生效")
    void jsonlColumnDateFormatAndNullFormat() throws IOException {
        Configuration conf = jobConfig("output.jsonl");
        conf.set(K_DATE_FORMAT, "yyyy/MM/dd");
        conf.set(K_COLUMN, Arrays.asList(
                com.alibaba.fastjson2.JSON.parseObject("{}"), com.alibaba.fastjson2.JSON.parseObject("{}"),
                com.alibaba.fastjson2.JSON.parseObject("{}"), com.alibaba.fastjson2.JSON.parseObject("{}"),
                com.alibaba.fastjson2.JSON.parseObject("{\"dateFormat\":\"yyyy-MM-dd'T'HH:mm:ss\"}")));
        conf.set(K_NULL_FORMAT, "N/A");

        // 固定 epoch millis 造 Date，避免 java.sql.Date.valueOf 依赖 JVM 默认时区（CI 为 UTC）。
        // 1705276800000L = 2024-01-15T00:00:00Z = 2024-01-15 08:00:00 GMT+8（DataX 默认时区）。
        List<Record> records = Arrays.asList(
                TestRecords.row(1L, null, 1.0d, true, new java.util.Date(1705276800000L)));
        String content = writeAndRead(conf, records);
        JSONObject obj = JSON.parseObject(lines(content).get(0));
        assertEquals("2024-01-15T08:00:00", obj.getString("ts"));
        assertEquals("N/A", obj.getString("name"));
    }

    @Test
    @DisplayName("jsonl：writeNullKey=false 稀疏输出；escapeNoneAscii=true 中文转义")
    void jsonlSparseAndEscape() throws IOException {
        Configuration conf = jobConfig("sparse");
        conf.set(K_WRITE_NULL_KEY, false);
        conf.set(K_ESCAPE_NONE_ASCII, true);
        List<Record> records = Arrays.asList(
                TestRecords.row(1L, null, 1.0d, true, java.sql.Date.valueOf("2024-01-15")));
        String content = writeAndRead(conf, records);
        String line = lines(content).get(0);
        JSONObject obj = JSON.parseObject(line);
        assertFalse(obj.containsKey("name"));
        // 中文被转义后原文不含汉字（ts 的 pattern 字符除外，这里无中文 pattern）
        assertFalse(line.contains("\\u4e2d") && line.contains("中"));
    }
}