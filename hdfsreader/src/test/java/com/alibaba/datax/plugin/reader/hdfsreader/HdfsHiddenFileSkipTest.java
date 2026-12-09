package com.alibaba.datax.plugin.reader.hdfsreader;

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
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 覆盖 issue #717：hdfsreader 目录扫描把 Hive/Spark 元数据文件当数据文件。
 *
 * <p>根因：{@code DFSUtil.addSourceFileByType} 原先只对 fileType=ORC 跳过以 _ / . 开头的
 * 隐藏文件；TEXT/CSV/RC/SEQ/PARQUET 仍会把 {@code _orc_acid_version}、{@code _SUCCESS}、
 * {@code _common_metadata}、{@code _metadata} 等元数据文件纳入读取：
 * <ul>
 *   <li>TEXT/CSV：超小元数据文件（如 1 字节的 {@code _orc_acid_version}）触发
 *       {@code isORCFile} 越界，报 HdfsReader-10；较大的隐藏文件则被当数据读入（脏数据）。</li>
 *   <li>RC/SEQ：元数据文件类型校验不匹配，报 HdfsReader-12，整个任务失败。</li>
 *   <li>PARQUET：类型校验恒真，元数据文件被纳入后读取失败。</li>
 * </ul>
 *
 * <p>修复：目录扫描对所有 fileType 一律跳过 _ / . 开头的隐藏/元数据文件，
 * 与 Hadoop {@code FileInputFormat.hiddenFileFilter} 的口径一致；正常数据文件不受影响。
 *
 * <p>不依赖 HDFS / 真实中间件：用 {@code fs.defaultFS=file:///} 走本地文件系统，
 * 现场构造各类型数据文件与元数据文件，直接验证 {@code getAllFiles} 的扫描结果。
 */
public class HdfsHiddenFileSkipTest {

    @TempDir
    File tempDir;

    private static final String ACID_SCHEMA =
            "struct<operation:int,originalTransaction:bigint,bucket:int,rowId:bigint,"
                    + "currentTransaction:bigint,row:struct<a:string,b:int>>";

    // ---------- 纯逻辑：隐藏文件判定 ----------

    @Test
    public void hiddenFilePredicateCoversMetaAndHiddenNames() {
        // Hive ACID / Hadoop / Spark 元数据与隐藏文件
        assertTrue(HdfsPathFilter.isHiddenFile(new Path("/t/_orc_acid_version")));
        assertTrue(HdfsPathFilter.isHiddenFile(new Path("/t/_SUCCESS")));
        assertTrue(HdfsPathFilter.isHiddenFile(new Path("/t/_common_metadata")));
        assertTrue(HdfsPathFilter.isHiddenFile(new Path("/t/_metadata")));
        assertTrue(HdfsPathFilter.isHiddenFile(new Path("/t/.bucket_00000.crc")));
        assertTrue(HdfsPathFilter.isHiddenFile(new Path("/t/.hidden")));
        // 正常数据文件：_ / . 出现在名字中间或结尾不算隐藏
        assertFalse(HdfsPathFilter.isHiddenFile(new Path("/t/bucket_00000")));
        assertFalse(HdfsPathFilter.isHiddenFile(new Path("/t/000000_0")));
        assertFalse(HdfsPathFilter.isHiddenFile(new Path("/t/part-00000")));
        assertFalse(HdfsPathFilter.isHiddenFile(new Path("/t/data.txt")));
        assertFalse(HdfsPathFilter.isHiddenFile(new Path("/t/my.data.txt")));
        assertFalse(HdfsPathFilter.isHiddenFile(new Path("/t/delta_0000001_0000001_0000")));
    }

    // ---------- ORC：Hive ACID 目录结构（base / delta 嵌套） ----------

    @Test
    public void orcAcidTableLayoutSkipsVersionFilesInBaseAndDeltas() throws Exception {
        File table = new File(tempDir, "test_imsi_orc");
        // Hive 3 ACID 表目录：base_* 与多个 delta_*，每个目录里都有 _orc_acid_version + bucket 文件
        File base = new File(table, "base_0000001");
        File delta1 = new File(table, "delta_0000001_0000001_0000");
        File delta2 = new File(table, "delta_0000002_0000002_0000");
        assertTrue(base.mkdirs() && delta1.mkdirs() && delta2.mkdirs());
        for (File dir : Arrays.asList(base, delta1, delta2)) {
            writeAcidOrc(new File(dir, "bucket_00000"));
            Files.write(new File(dir, "_orc_acid_version").toPath(), "2".getBytes(StandardCharsets.UTF_8));
        }
        // 表根目录可能还有 _SUCCESS
        Files.write(new File(table, "_SUCCESS").toPath(), new byte[0]);

        Set<String> names = scanNames(table.getAbsolutePath(), "orc");
        // 只保留 3 个 bucket 数据文件，所有 _orc_acid_version / _SUCCESS 均被跳过
        assertEquals(new TreeSet<>(Arrays.asList("bucket_00000")), names);
        assertEquals(3, scan(table.getAbsolutePath(), "orc").size());
    }

    @Test
    public void orcDirSkipsNonEmptyHiddenFiles() throws Exception {
        File dir = mkdir("orc_hidden");
        writeNormalOrc(new File(dir, "data.orc"));
        Files.write(new File(dir, "_orc_acid_version").toPath(), "2".getBytes(StandardCharsets.UTF_8));
        Files.write(new File(dir, "_SUCCESS").toPath(), new byte[0]);
        // .crc 在本地 ChecksumFileSystem 下会被 listStatus 隐藏，这里用 _ 前缀文件验证即可
        assertEquals(new TreeSet<>(Arrays.asList("data.orc")), scanNames(dir.getAbsolutePath(), "orc"));
    }

    // ---------- TEXT / CSV：超小元数据文件不再触发 HdfsReader-10 ----------

    @Test
    public void textDirWithTinyAcidVersionDoesNotThrow() throws Exception {
        File dir = mkdir("text_tiny");
        Files.write(new File(dir, "data.txt").toPath(), "a|b\n".getBytes(StandardCharsets.UTF_8));
        // 1 字节元数据文件：修复前 isORCFile 越界 → HdfsReader-10
        Files.write(new File(dir, "_orc_acid_version").toPath(), "2".getBytes(StandardCharsets.UTF_8));
        assertEquals(new TreeSet<>(Arrays.asList("data.txt")), scanNames(dir.getAbsolutePath(), "text"));
    }

    @Test
    public void csvDirWithTinyAcidVersionDoesNotThrow() throws Exception {
        File dir = mkdir("csv_tiny");
        Files.write(new File(dir, "data.csv").toPath(), "a,b\n".getBytes(StandardCharsets.UTF_8));
        Files.write(new File(dir, "_orc_acid_version").toPath(), "2".getBytes(StandardCharsets.UTF_8));
        assertEquals(new TreeSet<>(Arrays.asList("data.csv")), scanNames(dir.getAbsolutePath(), "csv"));
    }

    @Test
    public void textDirSkipsNonEmptyHiddenFilesButReadsNormalText() throws Exception {
        File dir = mkdir("text_hidden");
        Files.write(new File(dir, "data.txt").toPath(), "xxxx".getBytes(StandardCharsets.UTF_8));
        // 非超小隐藏文件：修复前会被当成 TEXT 数据读入（脏数据），修复后跳过
        Files.write(new File(dir, "_hidden.txt").toPath(), "yyyy".getBytes(StandardCharsets.UTF_8));
        Files.write(new File(dir, "_SUCCESS").toPath(), "ok".getBytes(StandardCharsets.UTF_8));
        assertEquals(new TreeSet<>(Arrays.asList("data.txt")), scanNames(dir.getAbsolutePath(), "text"));
    }

    // ---------- RC / SEQ：元数据文件不再触发 HdfsReader-12 ----------

    @Test
    public void rcDirWithTinyAcidVersionDoesNotThrow() throws Exception {
        File dir = mkdir("rc_tiny");
        Files.write(new File(dir, "data.rc").toPath(), new byte[]{'R', 'C', 'F', 1, 0});
        Files.write(new File(dir, "_orc_acid_version").toPath(), "2".getBytes(StandardCharsets.UTF_8));
        assertEquals(new TreeSet<>(Arrays.asList("data.rc")), scanNames(dir.getAbsolutePath(), "rc"));
    }

    @Test
    public void seqDirWithTinyAcidVersionDoesNotThrow() throws Exception {
        File dir = mkdir("seq_tiny");
        Files.write(new File(dir, "data.seq").toPath(), new byte[]{'S', 'E', 'Q', 6});
        Files.write(new File(dir, "_orc_acid_version").toPath(), "2".getBytes(StandardCharsets.UTF_8));
        assertEquals(new TreeSet<>(Arrays.asList("data.seq")), scanNames(dir.getAbsolutePath(), "seq"));
    }

    // ---------- PARQUET：_common_metadata / _metadata 不再被纳入 ----------

    @Test
    public void parquetDirSkipsCommonMetadataAndMetadata() throws Exception {
        File dir = mkdir("pq_meta");
        Files.write(new File(dir, "part-0000.parquet").toPath(), new byte[]{'P', 'A', 'R', '1'});
        Files.write(new File(dir, "_common_metadata").toPath(), new byte[]{'P', 'A', 'R', '1'});
        Files.write(new File(dir, "_metadata").toPath(), new byte[]{'P', 'A', 'R', '1'});
        Files.write(new File(dir, "_SUCCESS").toPath(), new byte[0]);
        assertEquals(new TreeSet<>(Arrays.asList("part-0000.parquet")), scanNames(dir.getAbsolutePath(), "parquet"));
    }

    // ---------- glob 路径同样跳过隐藏文件 ----------

    @Test
    public void globPathSkipsHiddenFiles() throws Exception {
        File dir = mkdir("glob_dir");
        Files.write(new File(dir, "data.txt").toPath(), "a|b\n".getBytes(StandardCharsets.UTF_8));
        Files.write(new File(dir, "_orc_acid_version").toPath(), "2".getBytes(StandardCharsets.UTF_8));
        Files.write(new File(dir, "_SUCCESS").toPath(), new byte[0]);
        assertEquals(new TreeSet<>(Arrays.asList("data.txt")),
                scanNames(dir.getAbsolutePath() + "/*", "text"));
    }

    // ---------- 回归：正常文件不受影响 ----------

    @Test
    public void normalFilesWithoutHiddenPrefixAreAllRead() throws Exception {
        File dir = mkdir("normal_only");
        // 名字里含 _ / . 但不以它们开头的数据文件，必须全部保留
        Files.write(new File(dir, "part_00000").toPath(), "xxxx".getBytes(StandardCharsets.UTF_8));
        Files.write(new File(dir, "000000_0").toPath(), "xxxx".getBytes(StandardCharsets.UTF_8));
        Files.write(new File(dir, "my.data.txt").toPath(), "xxxx".getBytes(StandardCharsets.UTF_8));
        assertEquals(new TreeSet<>(Arrays.asList("part_00000", "000000_0", "my.data.txt")),
                scanNames(dir.getAbsolutePath(), "text"));
    }

    @Test
    public void normalOrcFilesAllRead() throws Exception {
        File dir = mkdir("normal_orc");
        writeNormalOrc(new File(dir, "000000_0"));
        writeNormalOrc(new File(dir, "000001_0"));
        assertEquals(new TreeSet<>(Arrays.asList("000000_0", "000001_0")),
                scanNames(dir.getAbsolutePath(), "orc"));
    }

    @Test
    public void dirWithOnlyHiddenFilesYieldsNoDataFiles() throws Exception {
        File dir = mkdir("only_hidden");
        Files.write(new File(dir, "_orc_acid_version").toPath(), "2".getBytes(StandardCharsets.UTF_8));
        Files.write(new File(dir, "_SUCCESS").toPath(), new byte[0]);
        assertTrue(scan(dir.getAbsolutePath(), "orc").isEmpty());
    }

    @Test
    public void explicitlyListedHiddenFileIsAlsoSkipped() throws Exception {
        File dir = mkdir("explicit_hidden");
        File meta = new File(dir, "_orc_acid_version");
        Files.write(meta.toPath(), "2".getBytes(StandardCharsets.UTF_8));
        // path 直接指向元数据文件时同样按隐藏文件约定跳过，
        // 与 Hadoop FileInputFormat 对显式输入路径也应用 hiddenFileFilter 的口径一致
        assertTrue(scan(meta.getAbsolutePath(), "text").isEmpty());
    }

    // ---------- Mockito：隐藏文件在类型检查之前就被短路 ----------

    @Test
    public void hiddenFilesNeverReachTypeCheck() throws Exception {
        File dir = mkdir("no_typecheck");
        Files.write(new File(dir, "data.txt").toPath(), "a|b\n".getBytes(StandardCharsets.UTF_8));
        Files.write(new File(dir, "_orc_acid_version").toPath(), "2".getBytes(StandardCharsets.UTF_8));
        Files.write(new File(dir, "_SUCCESS").toPath(), "ok".getBytes(StandardCharsets.UTF_8));

        // 报错点在 checkHdfsFileType（isORCFile 越界 / 类型不匹配）。
        // 用 spy 验证：隐藏文件根本不进入类型检查，只有正常数据文件才接受检查。
        DFSUtil spy = Mockito.spy(newDfs());
        HashSet<String> files = spy.getAllFiles(
                Collections.singletonList(dir.getAbsolutePath()), "text", false, null);
        assertEquals(1, files.size());
        Mockito.verify(spy, Mockito.never()).checkHdfsFileType(
                ArgumentMatchers.argThat(p -> p != null
                        && (p.endsWith("_orc_acid_version") || p.endsWith("_SUCCESS"))),
                ArgumentMatchers.anyString());
        Mockito.verify(spy, Mockito.times(1)).checkHdfsFileType(
                ArgumentMatchers.argThat(p -> p != null && p.endsWith("data.txt")),
                ArgumentMatchers.eq("text"));
    }

    // ---------- helpers ----------

    private File mkdir(String name) {
        File dir = new File(tempDir, name);
        assertTrue(dir.mkdirs());
        return dir;
    }

    private static DFSUtil newDfs() {
        return new DFSUtil(Configuration.from("{\"defaultFS\":\"file:///\"}"));
    }

    private HashSet<String> scan(String path, String fileType) {
        return newDfs().getAllFiles(Collections.singletonList(path), fileType, false, null);
    }

    private Set<String> scanNames(String path, String fileType) {
        Set<String> names = new TreeSet<>();
        for (String f : scan(path, fileType)) {
            names.add(new Path(f).getName());
        }
        return names;
    }

    private static org.apache.hadoop.conf.Configuration localConf() {
        org.apache.hadoop.conf.Configuration conf = new org.apache.hadoop.conf.Configuration();
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    private static void writeNormalOrc(File file) throws Exception {
        TypeDescription schema = TypeDescription.fromString("struct<a:string,b:int>");
        Writer writer = OrcFile.createWriter(new Path(file.getAbsolutePath()),
                OrcFile.writerOptions(localConf()).setSchema(schema).overwrite(true));
        VectorizedRowBatch batch = schema.createRowBatch();
        batch.size = 1;
        ((BytesColumnVector) batch.cols[0]).setVal(0, "a1".getBytes(StandardCharsets.UTF_8));
        ((LongColumnVector) batch.cols[1]).vector[0] = 11;
        writer.addRowBatch(batch);
        writer.close();
    }

    private static void writeAcidOrc(File file) throws Exception {
        TypeDescription schema = TypeDescription.fromString(ACID_SCHEMA);
        Writer writer = OrcFile.createWriter(new Path(file.getAbsolutePath()),
                OrcFile.writerOptions(localConf()).setSchema(schema).overwrite(true));
        VectorizedRowBatch batch = schema.createRowBatch();
        batch.size = 1;
        StructColumnVector row = (StructColumnVector) batch.cols[5];
        ((BytesColumnVector) row.fields[0]).setVal(0, "a1".getBytes(StandardCharsets.UTF_8));
        ((LongColumnVector) row.fields[1]).vector[0] = 11;
        writer.addRowBatch(batch);
        writer.close();
    }
}