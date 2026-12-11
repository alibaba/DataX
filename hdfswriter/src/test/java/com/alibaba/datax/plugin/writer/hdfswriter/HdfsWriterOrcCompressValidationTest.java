package com.alibaba.datax.plugin.writer.hdfswriter;

import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * issue #472：ORC compress 端到端行为验证。
 *
 * <p>走 Job.init → split → Task.init → Task.startWrite 全链路，在本地文件系统写出 ORC，
 * 读文件 footer 校验最终压缩类型。参数校验层的用例见 {@link OrcFileCompressTest}。
 *
 * <p>兼容性约束：未配置 compress 的存量作业，输出必须仍为 Hive 默认 ZLIB；
 * 显式 NONE 则必须真正不压缩。
 */
class HdfsWriterOrcCompressValidationTest {

    @TempDir
    java.io.File tempDir;

    private Configuration jobConf(String compress) {
        Configuration conf = Configuration.newDefault();
        conf.set(Key.DEFAULT_FS, "file:///");
        conf.set(Key.FILE_TYPE, "orc");
        conf.set(Key.PATH, tempDir.getAbsolutePath());
        conf.set(Key.FILE_NAME, "data");
        conf.set(Key.WRITE_MODE, "append");
        conf.set(Key.FIELD_DELIMITER, "\t");
        conf.set(Key.ENCODING, "UTF-8");
        List<Map<String, String>> columns = new ArrayList<Map<String, String>>();
        Map<String, String> id = new HashMap<String, String>();
        id.put(Key.NAME, "id");
        id.put(Key.TYPE, "bigint");
        columns.add(id);
        Map<String, String> name = new HashMap<String, String>();
        name.put(Key.NAME, "name");
        name.put(Key.TYPE, "string");
        columns.add(name);
        conf.set(Key.COLUMN, columns);
        if (null != compress) {
            conf.set(Key.COMPRESS, compress);
        }
        return conf;
    }

    private static HdfsWriter.Job initJob(Configuration conf) {
        HdfsWriter.Job job = new HdfsWriter.Job();
        job.setPluginJobConf(conf);
        job.init();
        return job;
    }

    @Test
    void noneAndSnappyStillAccepted() {
        initJob(jobConf("NONE"));
        initJob(jobConf("SNAPPY"));
    }

    private static RecordReceiver twoRecords() {
        Record first = TestRecords.record();
        first.addColumn(new LongColumn(1L));
        first.addColumn(new StringColumn("alice"));
        Record second = TestRecords.record();
        second.addColumn(new LongColumn(2L));
        second.addColumn(new StringColumn("bob"));
        RecordReceiver receiver = mock(RecordReceiver.class);
        when(receiver.getFromReader()).thenReturn(first, second, null);
        return receiver;
    }

    /** 走 Job.init → split → Task.init → Task.startWrite 全链路，返回写出的 ORC 文件。 */
    private Path writeThroughPipeline(Configuration conf) {
        HdfsWriter.Job job = initJob(conf);
        List<Configuration> taskConfs = job.split(1);
        assertEquals(1, taskConfs.size());
        Configuration taskConf = taskConfs.get(0);

        HdfsWriter.Task task = new HdfsWriter.Task();
        task.setPluginJobConf(taskConf);
        task.setTaskPluginCollector(mock(TaskPluginCollector.class));
        task.init();
        task.startWrite(twoRecords());

        return new Path(taskConf.getString(Key.FILE_NAME));
    }

    private static CompressionKind footerCompression(Path file) throws IOException {
        Reader reader = OrcFile.createReader(file,
                OrcFile.readerOptions(new org.apache.hadoop.conf.Configuration()));
        assertEquals(2L, reader.getNumberOfRows());
        return reader.getCompressionKind();
    }

    /** 兼容性锁定：未配置 compress 的存量作业，端到端输出仍为 Hive 默认 ZLIB。 */
    @Test
    void endToEndUnsetStillWritesZlib() throws IOException {
        assertEquals(CompressionKind.ZLIB, footerCompression(writeThroughPipeline(jobConf(null))));
    }

    @Test
    void endToEndExplicitNoneWritesUncompressed() throws IOException {
        assertEquals(CompressionKind.NONE, footerCompression(writeThroughPipeline(jobConf("NONE"))));
    }

    @Test
    void endToEndSnappyWritesSnappy() throws IOException {
        assertEquals(CompressionKind.SNAPPY, footerCompression(writeThroughPipeline(jobConf("SNAPPY"))));
    }

    @Test
    void endToEndZlibWritesZlib() throws IOException {
        assertEquals(CompressionKind.ZLIB, footerCompression(writeThroughPipeline(jobConf("ZLIB"))));
    }
}