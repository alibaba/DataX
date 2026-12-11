package com.alibaba.datax.plugin.writer.txtfilewriter;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.unstructuredstorage.writer.Key;

import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

/**
 * TxtFileWriter 文件命名与 writeMode 单元测试（issue #2278）。
 *
 * 覆盖：
 * 1. split 生成的随机后缀必须位于扩展名之前：output.csv -> output__随机后缀.csv；
 * 2. fileName 未写扩展名时按 fileFormat 自动补全（csv -> .csv，text -> .txt）；
 * 3. fileName 自带扩展名时原样保留，不被 fileFormat 覆盖；
 * 4. 重名重试逻辑保持不变；
 * 5. writeMode truncate/nonConflict 同时兼容新旧两种命名，且不误伤无关文件；
 * 6. Task 端到端写出的真实文件名与内容。
 *
 * 随机后缀通过 mockStatic(UUID.class) 固定，保证断言是精确文件名而不是宽松匹配。
 * 注意默认 answer 必须用 CALLS_REAL_METHODS：UUID.toString() 内部依赖私有静态方法
 * digits()，若被一并 mock 掉，所有 UUID 的 toString 结果相同，split 的重名重试
 * 会死循环。只 stub randomUUID()，其余静态方法走真实实现。
 */
@DisplayName("TxtFileWriter 文件命名与 writeMode 测试")
public class TxtFileWriterFileNameTest {

    /** 固定的 UUID 及其对应的随机后缀（'-' 替换为 '_'），用于精确断言。 */
    private static final UUID FIXED_UUID_1 = UUID.fromString("00000000-0000-0000-0000-000000000001");
    private static final UUID FIXED_UUID_2 = UUID.fromString("00000000-0000-0000-0000-000000000002");
    private static final String RANDOM_SUFFIX_1 = "00000000_0000_0000_0000_000000000001";
    private static final String RANDOM_SUFFIX_2 = "00000000_0000_0000_0000_000000000002";

    /** 新命名规则：base__随机后缀.扩展名；随机后缀是 UUID 的 '-' 替换为 '_'（8_4_4_4_12 段十六进制） */
    private static final String CSV_NAME_PATTERN = "output__[0-9a-f]{8}_[0-9a-f]{4}_[0-9a-f]{4}_[0-9a-f]{4}_[0-9a-f]{12}\\.csv";
    private static final String TXT_NAME_PATTERN = "output__[0-9a-f]{8}_[0-9a-f]{4}_[0-9a-f]{4}_[0-9a-f]{4}_[0-9a-f]{12}\\.txt";

    @TempDir
    File tempDir;

    private Configuration jobConfig(String fileName, String fileFormat, String writeMode) {
        Configuration conf = Configuration.from("{}");
        conf.set(Key.PATH, tempDir.getAbsolutePath());
        conf.set(Key.FILE_NAME, fileName);
        conf.set(Key.WRITE_MODE, writeMode);
        if (fileFormat != null) {
            conf.set(Key.FILE_FORMAT, fileFormat);
        }
        if ("jsonl".equalsIgnoreCase(fileFormat)) {
            // jsonl 校验要求 header 必填；命名测试只关心文件名，给最小 header
            conf.set(com.alibaba.datax.plugin.unstructuredstorage.writer.Key.HEADER,
                    Arrays.asList("a", "b"));
        }
        return conf;
    }

    private TxtFileWriter.Job newJob(Configuration conf) {
        TxtFileWriter.Job job = new TxtFileWriter.Job();
        job.setPluginJobConf(conf);
        job.init();
        return job;
    }

    private void touch(String name) throws IOException {
        assertTrue(new File(tempDir, name).createNewFile(), "创建测试文件失败: " + name);
    }

    private void assertRemainingFiles(String... expectedNames) {
        Set<String> actual = new HashSet<String>(Arrays.asList(tempDir.list()));
        assertEquals(new HashSet<String>(Arrays.asList(expectedNames)), actual);
    }

    // ------------------------------------------------------------------
    // 1. split 命名：随机后缀在扩展名之前；缺扩展名时按 fileFormat 补全
    // ------------------------------------------------------------------

    @ParameterizedTest(name = "fileName={0}, fileFormat={1} => {2}__随机后缀{3}")
    @CsvSource({
            // csv / text，带扩展名 / 不带扩展名
            "output.csv, csv, output, .csv",
            "output,     csv, output, .csv",
            "output.txt, text, output, .txt",
            "output,     text, output, .txt",
            // jsonl：缺扩展名补 .jsonl；自带扩展名原样保留
            "output.jsonl, jsonl, output, .jsonl",
            "output,       jsonl, output, .jsonl",
            "data.jsonl,   text,  data,   .jsonl",
            // fileName 自带扩展名时原样保留，不被 fileFormat 覆盖
            "data.csv,   text, data,   .csv",
            "data.txt,   csv,  data,   .txt",
            // 多点文件名只把最后一段当扩展名
            "archive.tar.gz, text, archive.tar, .gz"
    })
    @DisplayName("split：随机后缀插入在扩展名之前")
    void splitInsertsRandomSuffixBeforeExtension(String fileName, String fileFormat,
                                                 String expectedBase, String expectedExtension) {
        TxtFileWriter.Job job = newJob(jobConfig(fileName, fileFormat, "append"));
        try (MockedStatic<UUID> uuid = mockStatic(UUID.class, CALLS_REAL_METHODS)) {
            uuid.when(UUID::randomUUID).thenReturn(FIXED_UUID_1);
            List<Configuration> splits = job.split(1);
            assertEquals(1, splits.size());
            assertEquals(expectedBase + "__" + RANDOM_SUFFIX_1 + expectedExtension,
                    splits.get(0).getString(Key.FILE_NAME));
        }
    }

    @Test
    @DisplayName("split：未配置 fileFormat 时默认 text，自动补 .txt")
    void splitCompletesExtensionWithDefaultFileFormat() {
        TxtFileWriter.Job job = newJob(jobConfig("output", null, "append"));
        try (MockedStatic<UUID> uuid = mockStatic(UUID.class, CALLS_REAL_METHODS)) {
            uuid.when(UUID::randomUUID).thenReturn(FIXED_UUID_1);
            List<Configuration> splits = job.split(1);
            assertEquals("output__" + RANDOM_SUFFIX_1 + ".txt",
                    splits.get(0).getString(Key.FILE_NAME));
        }
    }

    @Test
    @DisplayName("split：多任务文件名互不相同，且其余配置项原样保留")
    void splitGeneratesUniqueNamesAndKeepsOtherConfig() {
        TxtFileWriter.Job job = newJob(jobConfig("output.csv", "csv", "append"));
        List<Configuration> splits = job.split(5);
        assertEquals(5, splits.size());
        Set<String> names = new HashSet<String>();
        for (Configuration each : splits) {
            String name = each.getString(Key.FILE_NAME);
            assertTrue(name.matches(CSV_NAME_PATTERN), "文件名不符合新命名规则: " + name);
            names.add(name);
            assertEquals(tempDir.getAbsolutePath(), each.getString(Key.PATH));
            assertEquals("csv", each.getString(Key.FILE_FORMAT));
            assertEquals("append", each.getString(Key.WRITE_MODE));
        }
        assertEquals(5, names.size(), "多任务文件名必须互不相同");
    }

    @Test
    @DisplayName("split：目录中已存在同名文件时重新生成随机后缀")
    void splitRetriesWhenFileNameAlreadyExists() throws IOException {
        touch("output__" + RANDOM_SUFFIX_1 + ".csv");
        TxtFileWriter.Job job = newJob(jobConfig("output.csv", "csv", "append"));
        try (MockedStatic<UUID> uuid = mockStatic(UUID.class, CALLS_REAL_METHODS)) {
            uuid.when(UUID::randomUUID).thenReturn(FIXED_UUID_1, FIXED_UUID_2);
            List<Configuration> splits = job.split(1);
            assertEquals("output__" + RANDOM_SUFFIX_2 + ".csv",
                    splits.get(0).getString(Key.FILE_NAME));
        }
    }

    @Test
    @DisplayName("split：同一批次内生成的文件名冲突时重新生成随机后缀")
    void splitRetriesWhenGeneratedNamesCollideWithinBatch() {
        TxtFileWriter.Job job = newJob(jobConfig("output.csv", "csv", "append"));
        try (MockedStatic<UUID> uuid = mockStatic(UUID.class, CALLS_REAL_METHODS)) {
            uuid.when(UUID::randomUUID).thenReturn(FIXED_UUID_1, FIXED_UUID_1, FIXED_UUID_2);
            List<Configuration> splits = job.split(2);
            assertEquals("output__" + RANDOM_SUFFIX_1 + ".csv",
                    splits.get(0).getString(Key.FILE_NAME));
            assertEquals("output__" + RANDOM_SUFFIX_2 + ".csv",
                    splits.get(1).getString(Key.FILE_NAME));
        }
    }

    // ------------------------------------------------------------------
    // 2. writeMode：truncate / nonConflict 兼容新旧命名，append 不清理
    // ------------------------------------------------------------------

    @Test
    @DisplayName("truncate：带扩展名的 fileName 能清理新旧两种命名，不误删无关文件")
    void truncateRemovesLegacyAndNewNamedFiles() throws IOException {
        touch("output.csv__legacy");   // 旧命名：扩展名在随机后缀之前
        touch("output__new.csv");      // 新命名：随机后缀在扩展名之前
        touch("output2.csv");          // 无关文件，不能删
        touch("keep.txt");             // 无关文件，不能删
        TxtFileWriter.Job job = newJob(jobConfig("output.csv", "csv", "truncate"));
        job.prepare();
        assertRemainingFiles("output2.csv", "keep.txt");
    }

    @Test
    @DisplayName("truncate：不带扩展名的 fileName 能清理新旧两种命名")
    void truncateRemovesFilesWhenFileNameHasNoExtension() throws IOException {
        touch("output__legacy");       // 旧版本写出：无扩展名
        touch("output__new.txt");      // 新版本写出：自动补 .txt
        touch("other.csv");            // 无关文件，不能删
        TxtFileWriter.Job job = newJob(jobConfig("output", null, "truncate"));
        job.prepare();
        assertRemainingFiles("other.csv");
    }

    @Test
    @DisplayName("nonConflict：检出新命名文件并报错")
    void nonConflictDetectsNewNamedFiles() throws IOException {
        touch("output__existing.csv");
        TxtFileWriter.Job job = newJob(jobConfig("output.csv", "csv", "nonConflict"));
        assertThrows(DataXException.class, job::prepare);
    }

    @Test
    @DisplayName("nonConflict：检出旧命名文件并报错（向后兼容）")
    void nonConflictDetectsLegacyNamedFiles() throws IOException {
        touch("output.csv__existing");
        TxtFileWriter.Job job = newJob(jobConfig("output.csv", "csv", "nonConflict"));
        assertThrows(DataXException.class, job::prepare);
    }

    @Test
    @DisplayName("nonConflict：无关文件不触发冲突")
    void nonConflictIgnoresUnrelatedFiles() throws IOException {
        touch("output2.csv");
        TxtFileWriter.Job job = newJob(jobConfig("output.csv", "csv", "nonConflict"));
        job.prepare();
        assertRemainingFiles("output2.csv");
    }

    @Test
    @DisplayName("append：写入前不做任何清理")
    void appendKeepsExistingFiles() throws IOException {
        touch("output.csv__legacy");
        touch("output__new.csv");
        TxtFileWriter.Job job = newJob(jobConfig("output.csv", "csv", "append"));
        job.prepare();
        assertRemainingFiles("output.csv__legacy", "output__new.csv");
    }

    @Test
    @DisplayName("不支持的 writeMode 仍然报错")
    void unsupportedWriteModeIsRejected() {
        assertThrows(DataXException.class,
                () -> newJob(jobConfig("output", "csv", "overwrite")));
    }

    // ------------------------------------------------------------------
    // 3. Task 端到端：真实写出的文件名与内容
    // ------------------------------------------------------------------

    private TxtFileWriter.Task newTask(Configuration taskConf) {
        TxtFileWriter.Task task = new TxtFileWriter.Task();
        task.setPluginJobConf(taskConf);
        task.setTaskPluginCollector(mock(TaskPluginCollector.class));
        task.init();
        return task;
    }

    private RecordReceiver singleRecordReceiver() {
        Record record = mock(Record.class);
        when(record.getColumnNumber()).thenReturn(2);
        when(record.getColumn(0)).thenReturn(new StringColumn("a"));
        when(record.getColumn(1)).thenReturn(new StringColumn("b"));
        RecordReceiver receiver = mock(RecordReceiver.class);
        when(receiver.getFromReader()).thenReturn(record, (Record) null);
        return receiver;
    }

    @Test
    @DisplayName("Task：fileFormat=csv 且 fileName 无扩展名，实际写出 output__随机后缀.csv")
    void taskWritesCsvFileWithCompletedExtension() throws IOException {
        TxtFileWriter.Job job = newJob(jobConfig("output", "csv", "append"));
        Configuration taskConf = job.split(1).get(0);
        String expectedName = taskConf.getString(Key.FILE_NAME);
        assertTrue(expectedName.matches(CSV_NAME_PATTERN), "文件名不符合新命名规则: " + expectedName);

        newTask(taskConf).startWrite(singleRecordReceiver());

        File written = new File(tempDir, expectedName);
        assertTrue(written.isFile(), "未找到实际写出的文件: " + expectedName);
        String content = FileUtils.readFileToString(written, StandardCharsets.UTF_8);
        assertEquals("a,b", content.trim());
        assertRemainingFiles(expectedName);
    }

    @Test
    @DisplayName("Task：fileFormat=text 且 fileName 带 .txt，实际写出 output__随机后缀.txt")
    void taskWritesTextFileKeepingGivenExtension() throws IOException {
        TxtFileWriter.Job job = newJob(jobConfig("output.txt", "text", "append"));
        Configuration taskConf = job.split(1).get(0);
        String expectedName = taskConf.getString(Key.FILE_NAME);
        assertTrue(expectedName.matches(TXT_NAME_PATTERN), "文件名不符合新命名规则: " + expectedName);

        newTask(taskConf).startWrite(singleRecordReceiver());

        File written = new File(tempDir, expectedName);
        assertTrue(written.isFile(), "未找到实际写出的文件: " + expectedName);
        String content = FileUtils.readFileToString(written, StandardCharsets.UTF_8);
        assertEquals("a,b", content.trim());
        assertRemainingFiles(expectedName);
    }

    @Test
    @DisplayName("Task：path 以分隔符结尾时拼接不出错")
    void taskWritesWhenPathEndsWithSeparator() throws IOException {
        Configuration conf = jobConfig("output.csv", "csv", "append");
        conf.set(Key.PATH, tempDir.getAbsolutePath() + File.separator);
        TxtFileWriter.Job job = newJob(conf);
        Configuration taskConf = job.split(1).get(0);
        String expectedName = taskConf.getString(Key.FILE_NAME);
        assertTrue(expectedName.matches(CSV_NAME_PATTERN), "文件名不符合新命名规则: " + expectedName);

        newTask(taskConf).startWrite(singleRecordReceiver());

        assertTrue(new File(tempDir, expectedName).isFile());
        assertRemainingFiles(expectedName);
    }
}