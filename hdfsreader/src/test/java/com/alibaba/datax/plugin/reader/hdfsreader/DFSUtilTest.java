package com.alibaba.datax.plugin.reader.hdfsreader;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * checkHdfsFileType 打开的输入流必须在所有路径上关闭（issue #1047：
 * 流未关闭导致 datanode 连接长期停留在 CLOSE_WAIT，最终耗尽端口）。
 *
 * 无 HDFS 环境：用 fs.defaultFS=file:/// 走本地文件系统，并以
 * {@link TrackingLocalFileSystem} 记录每次 open 返回的流，断言其已被 close。
 */
class DFSUtilTest {

    @TempDir
    File tempDir;

    /** 记录 open 返回的流，并跟踪 close 是否被调用。 */
    public static class TrackingLocalFileSystem extends RawLocalFileSystem {
        final List<TrackedStream> opened = new ArrayList<TrackedStream>();

        @Override
        public FSDataInputStream open(Path f, int bufferSize) throws IOException {
            TrackedStream in = new TrackedStream(super.open(f, bufferSize));
            opened.add(in);
            return in;
        }
    }

    /** 委托真实流，仅记录 close 调用。 */
    static class TrackedStream extends FSDataInputStream {
        boolean closed;

        TrackedStream(InputStream in) {
            super(in);
        }

        @Override
        public void close() throws IOException {
            closed = true;
            super.close();
        }
    }

    @BeforeEach
    void setUp() throws IOException {
        // 清掉 FileSystem 缓存，保证每个用例拿到全新的 TrackingLocalFileSystem
        FileSystem.closeAll();
    }

    @AfterEach
    void tearDown() throws IOException {
        FileSystem.closeAll();
    }

    @Test
    void textFileTypeMatchClosesStream() throws IOException {
        String path = writeText("data.txt", "a,b,c\n");
        DFSUtil dfsUtil = newDFSUtil();

        assertTrue(dfsUtil.checkHdfsFileType(path, "text"));

        assertSingleStreamClosed();
    }

    @Test
    void csvFileTypeMatchClosesStream() throws IOException {
        String path = writeText("data.csv", "a,b,c\n");
        DFSUtil dfsUtil = newDFSUtil();

        assertTrue(dfsUtil.checkHdfsFileType(path, "csv"));

        assertSingleStreamClosed();
    }

    @Test
    void orcTypeOnTextFileClosesStream() throws IOException {
        String path = writeText("data.txt", "a,b,c\n");
        DFSUtil dfsUtil = newDFSUtil();

        assertFalse(dfsUtil.checkHdfsFileType(path, "orc"));

        assertSingleStreamClosed();
    }

    @Test
    void rcTypeOnTextFileClosesStream() throws IOException {
        String path = writeText("data.txt", "a,b,c\n");
        DFSUtil dfsUtil = newDFSUtil();

        assertFalse(dfsUtil.checkHdfsFileType(path, "rc"));

        assertSingleStreamClosed();
    }

    @Test
    void seqTypeOnTextFileClosesStream() throws IOException {
        String path = writeText("data.txt", "a,b,c\n");
        DFSUtil dfsUtil = newDFSUtil();

        assertFalse(dfsUtil.checkHdfsFileType(path, "seq"));

        assertSingleStreamClosed();
    }

    @Test
    void parquetTypeEarlyReturnClosesStream() throws IOException {
        String path = writeText("data.txt", "a,b,c\n");
        DFSUtil dfsUtil = newDFSUtil();

        // PARQUET 分支提前 return true，同样不能泄漏已打开的流
        assertTrue(dfsUtil.checkHdfsFileType(path, "parquet"));

        assertSingleStreamClosed();
    }

    @Test
    void unknownFileTypeFallThroughClosesStream() throws IOException {
        String path = writeText("data.txt", "a,b,c\n");
        DFSUtil dfsUtil = newDFSUtil();

        // 未匹配任何分支，走方法末尾的 return false
        assertFalse(dfsUtil.checkHdfsFileType(path, "unknown"));

        assertSingleStreamClosed();
    }

    @Test
    void missingFileThrowsAndOpensNothing() throws IOException {
        DFSUtil dfsUtil = newDFSUtil();
        String missing = new File(tempDir, "no-such-file").getAbsolutePath();

        assertThrows(DataXException.class, () -> dfsUtil.checkHdfsFileType(missing, "text"));

        assertTrue(trackingFs().opened.isEmpty());
    }

    @Test
    void exceptionAfterOpenStillClosesStream() throws IOException {
        // 空文件按 ORC 检查时，isORCFile 内部抛 IndexOutOfBoundsException，
        // 异常路径上 finally 也必须关闭已打开的流
        String path = writeText("empty.orc", "");
        DFSUtil dfsUtil = newDFSUtil();

        assertThrows(DataXException.class, () -> dfsUtil.checkHdfsFileType(path, "orc"));

        assertSingleStreamClosed();
    }

    @Test
    void getOrcSchemaInfoClosesReaderStream() throws Exception {
        String path = writeOrcFile("data.orc");
        DFSUtil dfsUtil = newDFSUtil();

        // getAllColumnsCount 已并入 getOrcSchemaInfo（ACID 识别 + 有效列数），同样必须关闭 Reader
        Method method = DFSUtil.class.getDeclaredMethod("getOrcSchemaInfo", String.class);
        method.setAccessible(true);
        Object schemaInfo = method.invoke(dfsUtil, path);
        java.lang.reflect.Field countField = schemaInfo.getClass().getDeclaredField("columnCount");
        countField.setAccessible(true);
        int count = countField.getInt(schemaInfo);

        assertEquals(2, count);
        assertSingleStreamClosed();
    }

    @Test
    void orcTypeOnOrcFileReturnsTrueAndClosesStream() throws IOException {
        String path = writeOrcFile("data.orc");
        DFSUtil dfsUtil = newDFSUtil();

        assertTrue(dfsUtil.checkHdfsFileType(path, "orc"));

        assertSingleStreamClosed();
    }

    @Test
    void csvTypeOnOrcFileEarlyReturnFalseAndClosesStream() throws IOException {
        String path = writeOrcFile("data.orc");
        DFSUtil dfsUtil = newDFSUtil();

        // CSV/TEXT 分支命中 ORC 时提前 return false，同样必须关闭探测流
        assertFalse(dfsUtil.checkHdfsFileType(path, "csv"));

        assertSingleStreamClosed();
    }

    @Test
    void seqTypeOnSequenceFileReturnsTrueAndClosesStream() throws IOException {
        String path = writeSequenceFile("data.seq");
        DFSUtil dfsUtil = newDFSUtil();

        assertTrue(dfsUtil.checkHdfsFileType(path, "seq"));

        assertSingleStreamClosed();
    }

    @Test
    void rcTypeOnRcFileReturnsTrueAndClosesStream() throws IOException {
        String path = writeRcFile("data.rc");
        DFSUtil dfsUtil = newDFSUtil();

        assertTrue(dfsUtil.checkHdfsFileType(path, "rc"));

        assertSingleStreamClosed();
    }

    private void assertSingleStreamClosed() throws IOException {
        TrackingLocalFileSystem fs = trackingFs();
        assertEquals(1, fs.opened.size(), "should open exactly one stream");
        assertTrue(fs.opened.get(0).closed, "stream opened for type check must be closed");
    }

    private static DFSUtil newDFSUtil() {
        Configuration taskConfig = Configuration.from(
                "{\"defaultFS\":\"file:///\",\"hadoopConfig\":{\"fs.file.impl\":\""
                        + TrackingLocalFileSystem.class.getName() + "\"}}");
        return new DFSUtil(taskConfig);
    }

    private static TrackingLocalFileSystem trackingFs() throws IOException {
        return (TrackingLocalFileSystem) FileSystem.get(localConf());
    }

    private static org.apache.hadoop.conf.Configuration localConf() {
        org.apache.hadoop.conf.Configuration conf = new org.apache.hadoop.conf.Configuration();
        conf.set("fs.defaultFS", "file:///");
        conf.set("fs.file.impl", TrackingLocalFileSystem.class.getName());
        return conf;
    }

    private String writeText(String name, String content) throws IOException {
        File file = new File(tempDir, name);
        Files.write(file.toPath(), content.getBytes(StandardCharsets.UTF_8));
        return file.getAbsolutePath();
    }

    private String writeOrcFile(String name) throws IOException {
        File file = new File(tempDir, name);
        TypeDescription schema = TypeDescription.fromString("struct<a:string,b:int>");
        Writer writer = OrcFile.createWriter(new Path(file.getAbsolutePath()),
                OrcFile.writerOptions(localConf()).setSchema(schema).compress(CompressionKind.NONE));
        VectorizedRowBatch batch = schema.createRowBatch();
        BytesColumnVector a = (BytesColumnVector) batch.cols[0];
        LongColumnVector b = (LongColumnVector) batch.cols[1];
        a.setVal(0, "x".getBytes(StandardCharsets.UTF_8));
        b.vector[0] = 42;
        batch.size = 1;
        writer.addRowBatch(batch);
        writer.close();
        return file.getAbsolutePath();
    }

    private String writeSequenceFile(String name) throws IOException {
        File file = new File(tempDir, name);
        SequenceFile.Writer writer = SequenceFile.createWriter(localConf(),
                SequenceFile.Writer.file(new Path(file.getAbsolutePath())),
                SequenceFile.Writer.keyClass(LongWritable.class),
                SequenceFile.Writer.valueClass(Text.class));
        writer.append(new LongWritable(1), new Text("hello"));
        writer.close();
        return file.getAbsolutePath();
    }

    private String writeRcFile(String name) throws IOException {
        // isRCFile 依据文件头识别 RC：魔数 "RCF" + 版本号(<=1) + 是否压缩标志。
        // 写入该魔数头（版本 1、未压缩）即可触发 RC 分支
        byte[] rcHeader = new byte[]{'R', 'C', 'F', 1, 0};
        File file = new File(tempDir, name);
        Files.write(file.toPath(), rcHeader);
        return file.getAbsolutePath();
    }
}
