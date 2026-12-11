package com.alibaba.datax.plugin.writer.hdfswriter;

import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.orc.RecordReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ORC 压缩参数必须真正生效（issue #472）。
 *
 * <p>Hive 的 OrcOutputFormat 不读取 mapreduce.output.fileoutputformat.compress/.codec，
 * 压缩类型由 orc.compress 决定（未设置时回退 hive.exec.orc.default.compress，默认 ZLIB）。
 * 这里用本地文件系统真实写 ORC，再读文件 footer 校验压缩类型，而不是只断言配置键。
 *
 * <p>兼容性约束：未配置 compress 时不设置任何压缩键，输出与历史版本一致（Hive 默认 ZLIB）。
 *
 * <p>参数校验与 Job.init → split → Task.startWrite 全链路用例见
 * {@link HdfsWriterOrcCompressValidationTest}。
 */
public class OrcFileCompressTest {

    private static final int ROWS = 3;

    private static Configuration orcWriterConfig(String compress) {
        return orcWriterConfig(compress, null);
    }

    /** hadoopConfig 必须随初始 JSON 一起解析：Configuration.set 会把嵌套对象转成 HashMap，getString 拿不到 JSON。 */
    private static Configuration orcWriterConfig(String compress, String hadoopConfigJson) {
        StringBuilder json = new StringBuilder("{"
                + "\"column\":[{\"name\":\"id\",\"type\":\"BIGINT\"},{\"name\":\"name\",\"type\":\"STRING\"}]");
        if (hadoopConfigJson != null) {
            json.append(",\"hadoopConfig\":").append(hadoopConfigJson);
        }
        json.append("}");
        Configuration config = Configuration.from(json.toString());
        if (compress != null) {
            config.set(Key.COMPRESS, compress);
        }
        return config;
    }

    private static Record record(int i) {
        Record record = TestRecords.record();
        record.addColumn(new LongColumn(i));
        record.addColumn(new StringColumn("name_" + i));
        return record;
    }

    private static RecordReceiver receiver() {
        RecordReceiver receiver = Mockito.mock(RecordReceiver.class);
        Mockito.when(receiver.getFromReader())
                .thenReturn(record(0), record(1), record(2), null);
        return receiver;
    }

    /** 用本地文件系统走真实的 orcFileStartWrite 写路径，返回写出的文件。 */
    private static Path writeOrc(Configuration config, java.nio.file.Path dir) throws IOException {
        HdfsHelper helper = new HdfsHelper();
        helper.getFileSystem("file:///", config);
        Path file = new Path(dir.toUri().toString() + "/data.orc");
        helper.orcFileStartWrite(receiver(), config, file.toString(),
                Mockito.mock(TaskPluginCollector.class));
        return file;
    }

    private static Reader openReader(Path file) throws IOException {
        org.apache.hadoop.conf.Configuration conf = new org.apache.hadoop.conf.Configuration();
        return OrcFile.createReader(file,
                OrcFile.readerOptions(conf).filesystem(file.getFileSystem(conf)));
    }

    private static CompressionKind writeAndReadCompression(String compress, java.nio.file.Path dir)
            throws IOException {
        Path file = writeOrc(orcWriterConfig(compress), dir);
        try (Reader reader = openReader(file)) {
            assertEquals(ROWS, reader.getNumberOfRows());
            return reader.getCompressionKind();
        }
    }

    @Test
    public void compressNoneWritesUncompressedOrc(@TempDir java.nio.file.Path dir) throws IOException {
        assertEquals(CompressionKind.NONE, writeAndReadCompression("NONE", dir));
    }

    @Test
    public void compressSnappyWritesSnappyOrc(@TempDir java.nio.file.Path dir) throws IOException {
        assertEquals(CompressionKind.SNAPPY, writeAndReadCompression("SNAPPY", dir));
    }

    @Test
    public void compressZlibWritesZlibOrc(@TempDir java.nio.file.Path dir) throws IOException {
        assertEquals(CompressionKind.ZLIB, writeAndReadCompression("ZLIB", dir));
    }

    /** 未配置 compress：不设置压缩键，沿用 Hive 默认 ZLIB，与历史版本行为一致。 */
    @Test
    public void unsetCompressKeepsHiveDefaultZlib(@TempDir java.nio.file.Path dir) throws IOException {
        assertEquals(CompressionKind.ZLIB, writeAndReadCompression(null, dir));
    }

    @Test
    public void compressIsCaseInsensitiveAndTrimmed(@TempDir java.nio.file.Path dir) throws IOException {
        assertEquals(CompressionKind.SNAPPY, writeAndReadCompression("snappy", dir.resolve("lower")));
        assertEquals(CompressionKind.ZLIB, writeAndReadCompression(" Zlib ", dir.resolve("mixed")));
    }

    /** ORC 写入路径不识别 GzipCodec 等 Hadoop 压缩类，配置了必须报错而不是静默忽略。 */
    @Test
    public void unsupportedCompressIsRejected(@TempDir java.nio.file.Path dir) {
        assertThrows(DataXException.class, () -> writeAndReadCompression("GZIP", dir));
    }

    /** 未配置 compress 时，不覆盖用户通过 hadoopConfig 自行设置的压缩参数。 */
    @Test
    public void unsetCompressKeepsUserHadoopConfig(@TempDir java.nio.file.Path dir) throws IOException {
        Configuration config = orcWriterConfig(null, "{\"orc.compress\":\"SNAPPY\"}");
        Path file = writeOrc(config, dir);
        try (Reader reader = openReader(file)) {
            assertEquals(CompressionKind.SNAPPY, reader.getCompressionKind());
        }
    }

    /** 显式配置的 compress 优先于 hadoopConfig 里的压缩参数。 */
    @Test
    public void explicitCompressOverridesHadoopConfig(@TempDir java.nio.file.Path dir) throws IOException {
        Configuration config = orcWriterConfig("NONE", "{\"orc.compress\":\"SNAPPY\"}");
        Path file = writeOrc(config, dir);
        try (Reader reader = openReader(file)) {
            assertEquals(CompressionKind.NONE, reader.getCompressionKind());
        }
    }

    /** SNAPPY 由 ORC 内置纯 Java 编解码器实现：写出的数据要能原样读回。 */
    @Test
    public void snappyRowsCanBeDecoded(@TempDir java.nio.file.Path dir) throws IOException {
        Path file = writeOrc(orcWriterConfig("SNAPPY"), dir);
        try (Reader reader = openReader(file)) {
            assertEquals(CompressionKind.SNAPPY, reader.getCompressionKind());
            VectorizedRowBatch batch = reader.getSchema().createRowBatch();
            RecordReader rows = reader.rows();
            try {
                assertTrue(rows.nextBatch(batch));
                assertEquals(ROWS, batch.size);
                LongColumnVector ids = (LongColumnVector) batch.cols[0];
                BytesColumnVector names = (BytesColumnVector) batch.cols[1];
                for (int i = 0; i < ROWS; i++) {
                    assertEquals(i, ids.vector[i]);
                    assertEquals("name_" + i, names.toString(i));
                }
                assertFalse(rows.nextBatch(batch));
            } finally {
                rows.close();
            }
        }
    }

    @Test
    public void compressionKindNormalization() {
        assertEquals(CompressionKind.NONE, HdfsHelper.orcCompressionKind(" none "));
        assertEquals(CompressionKind.SNAPPY, HdfsHelper.orcCompressionKind("Snappy"));
        assertEquals(CompressionKind.ZLIB, HdfsHelper.orcCompressionKind("zlib"));
        assertThrows(DataXException.class, () -> HdfsHelper.orcCompressionKind("LZO"));
    }

    private static Configuration jobConfig(String compress, java.nio.file.Path dir) {
        Configuration config = Configuration.from("{"
                + "\"defaultFS\":\"file:///\","
                + "\"fileType\":\"ORC\","
                + "\"path\":\"" + dir.toAbsolutePath() + "\","
                + "\"fileName\":\"datax_orc\","
                + "\"writeMode\":\"append\","
                + "\"fieldDelimiter\":\",\","
                + "\"column\":[{\"name\":\"id\",\"type\":\"BIGINT\"},{\"name\":\"name\",\"type\":\"STRING\"}]"
                + "}");
        if (compress != null) {
            config.set(Key.COMPRESS, compress);
        }
        return config;
    }

    private static HdfsWriter.Job newJob(Configuration config) {
        HdfsWriter.Job job = new HdfsWriter.Job();
        job.setPluginJobConf(config);
        return job;
    }

    /** ZLIB 是新增的合法取值，参数校验必须放行。 */
    @Test
    public void jobAcceptsZlibForOrc(@TempDir java.nio.file.Path dir) {
        Configuration config = jobConfig("ZLIB", dir);
        newJob(config).init();
        assertEquals("ZLIB", config.getString(Key.COMPRESS));
    }

    /** 未配置时不能补写 NONE：NONE 是显式不压缩，未配置则沿用 Hive 默认压缩。 */
    @Test
    public void jobKeepsCompressUnsetWhenAbsent(@TempDir java.nio.file.Path dir) {
        Configuration config = jobConfig(null, dir);
        newJob(config).init();
        assertNull(config.getString(Key.COMPRESS));
    }

    /** ORC 配置 GZIP 在 master 上就被拒绝，修复后必须保持拒绝。 */
    @Test
    public void jobStillRejectsGzipForOrc(@TempDir java.nio.file.Path dir) {
        DataXException e = assertThrows(DataXException.class,
                () -> newJob(jobConfig("GZIP", dir)).init());
        assertTrue(e.getMessage().contains("ORC"), "报错信息应指明 ORC 支持的压缩类型: " + e.getMessage());
    }
}