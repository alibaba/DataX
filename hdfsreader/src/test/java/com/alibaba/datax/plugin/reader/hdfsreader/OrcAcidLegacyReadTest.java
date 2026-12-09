package com.alibaba.datax.plugin.reader.hdfsreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.StructColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 覆盖 issue #1995：hdfsreader legacy ORC 读取路径对 Hive ACID（事务表）ORC 文件的处理。
 *
 * <p>不依赖 HDFS：用本地文件系统 + orc-core Writer 现场构造 ORC 文件，分别覆盖
 * 普通 ORC 与 ACID 布局（顶层 5 个事务元数据列 + row struct），以及 ACID 元数据/隐藏文件的跳过。
 */
public class OrcAcidLegacyReadTest {

    @TempDir
    File tempDir;

    private static final String NORMAL_SCHEMA = "struct<a:string,b:int>";
    private static final String ACID_SCHEMA =
            "struct<operation:int,originalTransaction:bigint,bucket:int,rowId:bigint,"
                    + "currentTransaction:bigint,row:struct<a:string,b:int>>";

    // ---------- schema 判断逻辑（纯逻辑，不落盘） ----------

    @Test
    public void acidSchemaIsRecognized() {
        assertTrue(DFSUtil.isAcidOrcSchema(TypeDescription.fromString(ACID_SCHEMA)));
    }

    @Test
    public void normalStructIsNotAcid() {
        assertFalse(DFSUtil.isAcidOrcSchema(TypeDescription.fromString(NORMAL_SCHEMA)));
    }

    @Test
    public void nullSchemaIsNotAcid() {
        assertFalse(DFSUtil.isAcidOrcSchema(null));
    }

    @Test
    public void nonStructRootIsNotAcid() {
        assertFalse(DFSUtil.isAcidOrcSchema(TypeDescription.fromString("int")));
    }

    @Test
    public void acidNamesButRowNotStructIsNotAcid() {
        // 字段名齐全，但 row 不是 struct（例如被写成 string），不应认定为 ACID
        assertFalse(DFSUtil.isAcidOrcSchema(TypeDescription.fromString(
                "struct<operation:int,originalTransaction:bigint,bucket:int,rowId:bigint,"
                        + "currentTransaction:bigint,row:string>")));
    }

    @Test
    public void reorderedOrPartialAcidNamesIsNotAcid() {
        // 顺序不一致
        assertFalse(DFSUtil.isAcidOrcSchema(TypeDescription.fromString(
                "struct<originalTransaction:bigint,operation:int,bucket:int,rowId:bigint,"
                        + "currentTransaction:bigint,row:struct<a:string>>")));
        // 缺少事务列
        assertFalse(DFSUtil.isAcidOrcSchema(TypeDescription.fromString(
                "struct<operation:int,bucket:int,rowId:bigint,currentTransaction:bigint,row:struct<a:string>>")));
        // 多出额外列
        assertFalse(DFSUtil.isAcidOrcSchema(TypeDescription.fromString(
                "struct<operation:int,originalTransaction:bigint,bucket:int,rowId:bigint,"
                        + "currentTransaction:bigint,row:struct<a:string>,extra:int>")));
    }

    // ---------- 隐藏文件判断 ----------

    @Test
    public void hiddenFilePredicate() {
        assertTrue(HdfsPathFilter.isHiddenFile(new Path("/t/_orc_acid_version")));
        assertTrue(HdfsPathFilter.isHiddenFile(new Path("/t/_SUCCESS")));
        assertTrue(HdfsPathFilter.isHiddenFile(new Path("/t/.bucket_00000.crc")));
        assertFalse(HdfsPathFilter.isHiddenFile(new Path("/t/bucket_00000")));
        assertFalse(HdfsPathFilter.isHiddenFile(new Path("/t/000000_0")));
    }

    // ---------- legacy 读取：普通 ORC 行为不变 ----------

    @Test
    public void normalOrcReadAllColumnsUnchanged() throws Exception {
        File file = new File(tempDir, "normal.orc");
        writeNormalOrc(file);

        List<Record> records = read(file, "{\"column\":[]}");
        assertEquals(2, records.size());
        assertEquals(2, records.get(0).getColumnNumber());
        assertEquals("a1", records.get(0).getColumn(0).asString());
        assertEquals("11", records.get(0).getColumn(1).asString());
        assertEquals("a2", records.get(1).getColumn(0).asString());
        assertEquals("22", records.get(1).getColumn(1).asString());
    }

    @Test
    public void normalOrcExplicitIndexUnchanged() throws Exception {
        File file = new File(tempDir, "normal.orc");
        writeNormalOrc(file);

        List<Record> records = read(file,
                "{\"column\":[{\"index\":0,\"type\":\"string\"},{\"index\":1,\"type\":\"long\"}]}");
        assertEquals(2, records.size());
        assertEquals("a1", records.get(0).getColumn(0).asString());
        assertEquals(Long.valueOf(11), records.get(0).getColumn(1).asLong());
    }

    // ---------- legacy 读取：ACID 自动取内层业务字段 ----------

    @Test
    public void acidOrcReadAllColumnsUnwrapsRow() throws Exception {
        File file = new File(tempDir, "bucket_00000");
        writeAcidOrc(file);

        List<Record> records = read(file, "{\"column\":[]}");
        assertEquals(2, records.size());
        // 关键断言：读到的是 row 内层的 2 个业务字段，而不是 6 个顶层列（5 事务列 + 1 个 struct 字符串）
        assertEquals(2, records.get(0).getColumnNumber());
        assertEquals("a1", records.get(0).getColumn(0).asString());
        assertEquals("11", records.get(0).getColumn(1).asString());
        assertEquals("a2", records.get(1).getColumn(0).asString());
        assertEquals("22", records.get(1).getColumn(1).asString());
    }

    @Test
    public void acidOrcExplicitIndexReadsInnerFields() throws Exception {
        File file = new File(tempDir, "bucket_00000");
        writeAcidOrc(file);

        List<Record> records = read(file,
                "{\"column\":[{\"index\":0,\"type\":\"string\"},{\"index\":1,\"type\":\"long\"}]}");
        assertEquals(2, records.size());
        assertEquals("a1", records.get(0).getColumn(0).asString());
        assertEquals(Long.valueOf(11), records.get(0).getColumn(1).asLong());
        assertEquals("a2", records.get(1).getColumn(0).asString());
        assertEquals(Long.valueOf(22), records.get(1).getColumn(1).asLong());
    }

    // ---------- ACID 元数据 / 隐藏文件跳过 ----------

    @Test
    public void orcDirSkipsAcidMetaAndHiddenFiles() throws Exception {
        File dir = new File(tempDir, "acid_table");
        assertTrue(dir.mkdirs());
        File data = new File(dir, "bucket_00000");
        writeAcidOrc(data);
        // 非空的 ACID 元数据文件与隐藏文件：master 会因 ORC 校验失败而报错，修复后应跳过
        Files.write(new File(dir, "_orc_acid_version").toPath(), "2".getBytes(StandardCharsets.UTF_8));
        Files.write(new File(dir, ".bucket_00000.crc").toPath(), new byte[]{1, 2, 3});
        Files.write(new File(dir, "_SUCCESS").toPath(), new byte[0]);

        DFSUtil dfs = new DFSUtil(Configuration.from("{\"defaultFS\":\"file:///\"}"));
        HashSet<String> files = dfs.getAllFiles(
                Collections.singletonList(dir.getAbsolutePath()), "orc", false, null);
        assertEquals(1, files.size());
        assertTrue(files.iterator().next().endsWith("bucket_00000"));
    }

    @Test
    public void textDirSkipsHiddenFilesButReadsNormalText() throws Exception {
        File dir = new File(tempDir, "text_dir");
        assertTrue(dir.mkdirs());
        // 文本内容取 >=4 字节：避开 isORCFile 对 <4 字节超小文件的越界问题，
        // 专门验证“非超小的隐藏文本文件”也不再被当成数据读入（issue #717）。
        Files.write(new File(dir, "data.txt").toPath(), "xxxx".getBytes(StandardCharsets.UTF_8));
        Files.write(new File(dir, "_hidden.txt").toPath(), "yyyy".getBytes(StandardCharsets.UTF_8));

        DFSUtil dfs = new DFSUtil(Configuration.from("{\"defaultFS\":\"file:///\"}"));
        HashSet<String> files = dfs.getAllFiles(
                Collections.singletonList(dir.getAbsolutePath()), "text", false, null);
        // #717：隐藏文件跳过不再限于 ORC，TEXT 同样跳过 _/. 开头的元数据文件，
        // 但正常文本文件 data.txt 仍须被读取。
        assertEquals(1, files.size());
        assertTrue(files.iterator().next().endsWith("data.txt"));
    }

    // ---------- 端到端：ACID 表目录扫描 + 读取（issue #717 场景） ----------

    @Test
    public void acidTableDirScanThenReadYieldsBusinessRows() throws Exception {
        File table = new File(tempDir, "acid_scan_read");
        File base = new File(table, "base_0000001");
        File delta = new File(table, "delta_0000001_0000001_0000");
        assertTrue(base.mkdirs() && delta.mkdirs());
        writeAcidOrc(new File(base, "bucket_00000"));
        writeAcidOrc(new File(delta, "bucket_00000"));
        Files.write(new File(base, "_orc_acid_version").toPath(), "2".getBytes(StandardCharsets.UTF_8));
        Files.write(new File(delta, "_orc_acid_version").toPath(), "2".getBytes(StandardCharsets.UTF_8));

        DFSUtil dfs = new DFSUtil(Configuration.from("{\"defaultFS\":\"file:///\"}"));
        HashSet<String> files = dfs.getAllFiles(
                Collections.singletonList(table.getAbsolutePath()), "orc", false, null);
        // 扫描后只剩 2 个 bucket 数据文件，_orc_acid_version 全部被跳过
        assertEquals(2, files.size());
        List<Record> all = new ArrayList<>();
        for (String f : files) {
            all.addAll(read(new File(java.net.URI.create(f)), "{\"column\":[]}"));
        }
        // 每个 bucket 2 行业务数据，读到的都是 row 内层字段而不是事务元数据
        assertEquals(4, all.size());
        for (Record r : all) {
            assertEquals(2, r.getColumnNumber());
            assertTrue("a1".equals(r.getColumn(0).asString()) || "a2".equals(r.getColumn(0).asString()));
        }
    }

    // ---------- helpers ----------

    private List<Record> read(File file, String sliceJson) {
        DFSUtil dfs = new DFSUtil(Configuration.from("{\"defaultFS\":\"file:///\"}"));
        CapturingRecordSender sender = new CapturingRecordSender();
        NoopCollector collector = new NoopCollector();
        dfs.orcFileStartRead(file.getAbsolutePath(), Configuration.from(sliceJson), sender, collector);
        assertTrue(collector.dirty.isEmpty(), "不应产生脏数据: " + collector.dirty);
        return sender.records;
    }

    private static org.apache.hadoop.conf.Configuration localConf() {
        org.apache.hadoop.conf.Configuration conf = new org.apache.hadoop.conf.Configuration();
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    private static void writeNormalOrc(File file) throws Exception {
        TypeDescription schema = TypeDescription.fromString(NORMAL_SCHEMA);
        Writer writer = OrcFile.createWriter(new Path(file.getAbsolutePath()),
                OrcFile.writerOptions(localConf()).setSchema(schema).overwrite(true));
        VectorizedRowBatch batch = schema.createRowBatch();
        batch.size = 2;
        BytesColumnVector a = (BytesColumnVector) batch.cols[0];
        LongColumnVector b = (LongColumnVector) batch.cols[1];
        a.setVal(0, "a1".getBytes(StandardCharsets.UTF_8));
        a.setVal(1, "a2".getBytes(StandardCharsets.UTF_8));
        b.vector[0] = 11;
        b.vector[1] = 22;
        writer.addRowBatch(batch);
        writer.close();
    }

    private static void writeAcidOrc(File file) throws Exception {
        TypeDescription schema = TypeDescription.fromString(ACID_SCHEMA);
        Writer writer = OrcFile.createWriter(new Path(file.getAbsolutePath()),
                OrcFile.writerOptions(localConf()).setSchema(schema).overwrite(true));
        VectorizedRowBatch batch = schema.createRowBatch();
        batch.size = 2;
        LongColumnVector operation = (LongColumnVector) batch.cols[0];
        LongColumnVector originalTransaction = (LongColumnVector) batch.cols[1];
        LongColumnVector bucket = (LongColumnVector) batch.cols[2];
        LongColumnVector rowId = (LongColumnVector) batch.cols[3];
        LongColumnVector currentTransaction = (LongColumnVector) batch.cols[4];
        StructColumnVector row = (StructColumnVector) batch.cols[5];
        BytesColumnVector a = (BytesColumnVector) row.fields[0];
        LongColumnVector b = (LongColumnVector) row.fields[1];
        for (int r = 0; r < 2; r++) {
            operation.vector[r] = 0;
            originalTransaction.vector[r] = 0;
            bucket.vector[r] = 0;
            rowId.vector[r] = r;
            currentTransaction.vector[r] = 0;
        }
        a.setVal(0, "a1".getBytes(StandardCharsets.UTF_8));
        a.setVal(1, "a2".getBytes(StandardCharsets.UTF_8));
        b.vector[0] = 11;
        b.vector[1] = 22;
        writer.addRowBatch(batch);
        writer.close();
    }

    /** 收集输出的 RecordSender，避免依赖 core 模块的 DefaultRecord。 */
    private static final class CapturingRecordSender implements RecordSender {
        final List<Record> records = new ArrayList<>();

        @Override
        public Record createRecord() {
            return new TestRecord();
        }

        @Override
        public void sendToWriter(Record record) {
            records.add(record);
        }

        @Override
        public void flush() {
        }

        @Override
        public void terminate() {
        }

        @Override
        public void shutdown() {
        }
    }

    private static final class NoopCollector extends TaskPluginCollector {
        final List<String> dirty = new ArrayList<>();

        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
            dirty.add(errorMessage);
        }

        @Override
        public void collectMessage(String key, String value) {
        }
    }

    /** 最小 Record 实现，仅用于单测收集列值。 */
    private static final class TestRecord implements Record {
        private final List<Column> columns = new ArrayList<>();
        private Map<String, String> meta = new HashMap<>();

        @Override
        public void addColumn(Column column) {
            columns.add(column);
        }

        @Override
        public void setColumn(int i, Column column) {
            columns.set(i, column);
        }

        @Override
        public Column getColumn(int i) {
            return columns.get(i);
        }

        @Override
        public int getColumnNumber() {
            return columns.size();
        }

        @Override
        public int getByteSize() {
            return 0;
        }

        @Override
        public int getMemorySize() {
            return 0;
        }

        @Override
        public void setMeta(Map<String, String> meta) {
            this.meta = meta;
        }

        @Override
        public Map<String, String> getMeta() {
            return meta;
        }

        @Override
        public String toString() {
            return columns.toString();
        }
    }
}