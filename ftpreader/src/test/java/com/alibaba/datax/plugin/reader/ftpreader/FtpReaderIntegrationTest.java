package com.alibaba.datax.plugin.reader.ftpreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.DriverLoaderTestSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FtpReader 的 Testcontainers 集成测试：起真实 ftp / sftp 服务并预置文件，
 * 直接驱动 {@link FtpReader.Job} / {@link FtpReader.Task} 的代码路径，
 * 验证「建连 → 列目录（含递归） → 打开文件流 → 按列定义解析」整条链路。
 *
 * <p>覆盖两种协议 × 多种文件类型（text / csv / gzip 压缩 / 子目录递归）以及
 * PR 引入的 privateKey 配置校验。</p>
 *
 * <p>容器兼容性说明见 {@link FtpTestContainers}。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DisplayName("FtpReader 真实 ftp/sftp 服务集成测试")
public class FtpReaderIntegrationTest {

    @Container
    private static final GenericContainer<?> FTP = FtpTestContainers.ftp();

    @Container
    private static final GenericContainer<?> SFTP;

    static {
        try {
            SFTP = FtpTestContainers.sftp();
        } catch (IOException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static int ftpPort;
    private static int sftpPort;

    /** 预置数据：三行，逗号分隔，五种类型。 */
    private static final List<String> PLAIN_ROWS = Arrays.asList(
            "1,Alice,95.5,true,2024-01-15",
            "2,Bob,87.25,false,2024-02-20",
            "3,Carol,77.75,true,2024-03-25");

    @BeforeAll
    public void setUp() throws Exception {
        // Job/Task.init 经 DriverLoader 加载 jsch：搭含 ext_libs 的插件布局并设 datax.home
        System.setProperty("datax.home", DriverLoaderTestSupport.buildPluginLayout(
                "ftp", "reader", "2.28.9",
                DriverLoaderTestSupport.versions(
                        "2.28.9", DriverLoaderTestSupport.findJar("jsch-2.28.9"),
                        "0.1.54", DriverLoaderTestSupport.findJar("jsch-0.1.54"),
                        "0.1.55", DriverLoaderTestSupport.findJar("jsch-0.1.55")))
                .toAbsolutePath().toString());
        ftpPort = FTP.getMappedPort(21);
        sftpPort = SFTP.getMappedPort(22);

        // 预置待读文件。
        // 注意：这里统一用「目录」而不是「单个文件路径」作为 reader 的 path。
        // 原因是 StandardFtpHelper.isFileExist() 依赖「从文件父目录 cwd 后执行 LIST <文件绝对路径>」，
        // 而 vsftpd 对「当前目录之外的文件路径」的 LIST 语义随版本变化（可能返回空列表），
        // 目录路径（先 cwd 再 LIST）才是稳定且更贴近真实用法的入口。
        String ftpDir = FtpTestContainers.ROOT + "/reader";
        seedPlainFile(FTP, ftpDir + "/plain", "plain.csv");
        seedPlainFile(FTP, ftpDir + "/nested/inner", "deep.csv");
        seedGzipFile(FTP, ftpDir + "/gz", "zipped.csv.gz");

        // sftp 开了 chroot，容器内真实路径 = ROOT + /upload
        String sftpDir = FtpTestContainers.ROOT + "/upload/reader";
        seedPlainFile(SFTP, sftpDir + "/plain", "plain.csv");
        seedGzipFile(SFTP, sftpDir + "/gz", "zipped.csv.gz");
    }

    @AfterAll
    public void tearDown() {
        System.clearProperty("datax.home");
    }

    // ------------------------------------------------------------------ ftp 读取

    @Test
    @DisplayName("ftp + csv：按列定义解析三种类型，行数与数值均正确")
    public void testFtpReadCsv() throws Exception {
        Configuration configuration = buildReaderConfig(
                "ftp", "127.0.0.1", ftpPort,
                FtpTestContainers.ROOT + "/reader/plain",
                null, typedColumns());

        List<Record> records = read(configuration);

        assertEquals(PLAIN_ROWS.size(), records.size(),
                "应读到全部 " + PLAIN_ROWS.size() + " 行");
        assertEquals(1L, records.get(0).getColumn(0).asLong().longValue());
        assertEquals("Alice", records.get(0).getColumn(1).asString());
        assertEquals(95.5d, records.get(0).getColumn(2).asDouble(), 0.001d);
        assertTrue(records.get(0).getColumn(3).asBoolean());
        assertEquals("Carol", records.get(2).getColumn(1).asString());
    }

    @Test
    @DisplayName("ftp + 目录 + 递归：子目录文件也被读到")
    public void testFtpReadDirectoryRecursively() throws Exception {
        Configuration configuration = buildReaderConfig(
                "ftp", "127.0.0.1", ftpPort,
                FtpTestContainers.ROOT + "/reader/nested",
                null, typedColumns());

        List<Record> records = read(configuration);

        // reader/nested/inner/deep.csv 共 3 行，跨两层子目录被递归找到
        assertEquals(PLAIN_ROWS.size(), records.size(),
                "目录递归读取应包含子目录中的文件");
    }

    @Test
    @DisplayName("ftp + gzip：压缩文件按 compress=gzip 正确解压解析")
    public void testFtpReadGzip() throws Exception {
        Configuration configuration = buildReaderConfig(
                "ftp", "127.0.0.1", ftpPort,
                FtpTestContainers.ROOT + "/reader/gz",
                "gzip", typedColumns());

        List<Record> records = read(configuration);

        assertEquals(PLAIN_ROWS.size(), records.size(), "gzip 文件应完整解压出全部行");
        assertEquals("Alice", records.get(0).getColumn(1).asString());
    }

    @Test
    @DisplayName("ftp + column=[\"*\"]：整行按分隔符拆成 5 个字符串列")
    public void testFtpReadWildcardColumn() throws Exception {
        Configuration configuration = buildReaderConfig(
                "ftp", "127.0.0.1", ftpPort,
                FtpTestContainers.ROOT + "/reader/plain",
                null, "[\"*\"]");

        List<Record> records = read(configuration);

        assertEquals(PLAIN_ROWS.size(), records.size());
        assertEquals(5, records.get(0).getColumnNumber(),
                "column 为 \"*\" 时应按分隔符把整行拆成 5 列");
        assertEquals("1", records.get(0).getColumn(0).asString());
    }

    @Test
    @DisplayName("ftp + 目录为空：Job.split 报 EMPTY_DIR_EXCEPTION")
    public void testFtpReadEmptyDirectoryFails() throws Exception {
        // 建一个空目录
        FTP.execInContainer("mkdir", "-p", FtpTestContainers.ROOT + "/empty");

        Configuration configuration = buildReaderConfig(
                "ftp", "127.0.0.1", ftpPort,
                FtpTestContainers.ROOT + "/empty",
                null, typedColumns());

        FtpReader.Job job = new FtpReader.Job();
        job.setPluginJobConf(configuration);
        job.init();
        try {
            job.prepare();
            Exception e = assertThrows(Exception.class, () -> job.split(1),
                    "空目录应当抛错而不是静默产出空结果");
            assertTrue(String.valueOf(e.getMessage()).contains("未能找到待读取的文件"),
                    "报错信息应提示没找到待读文件，实际: " + e.getMessage());
        } finally {
            job.destroy();
        }
    }

    // ----------------------------------------------------------------- sftp 读取

    @Test
    @DisplayName("sftp(密码) + csv：解压/解析链路与 ftp 一致")
    public void testSftpReadCsv() throws Exception {
        // chroot 后客户端视角的根是 /home/datax，故路径从 / 开始
        Configuration configuration = buildReaderConfig(
                "sftp", "127.0.0.1", sftpPort,
                "/upload/reader/plain",
                null, typedColumns());

        List<Record> records = read(configuration);

        assertEquals(PLAIN_ROWS.size(), records.size());
        assertEquals("Bob", records.get(1).getColumn(1).asString());
        assertEquals(87.25d, records.get(1).getColumn(2).asDouble(), 0.001d);
        assertFalse(records.get(1).getColumn(3).asBoolean());
    }

    @Test
    @DisplayName("sftp + gzip：压缩文件读取正常")
    public void testSftpReadGzip() throws Exception {
        Configuration configuration = buildReaderConfig(
                "sftp", "127.0.0.1", sftpPort,
                "/upload/reader/gz",
                "gzip", typedColumns());

        List<Record> records = read(configuration);

        assertEquals(PLAIN_ROWS.size(), records.size());
        assertEquals("Carol", records.get(2).getColumn(1).asString());
    }

    // ------------------------------------------------ PR 引入的配置校验（无需容器）

    @Test
    @DisplayName("ftp 协议只配 privateKey：初始化即报错并指明协议不支持")
    public void testFtpProtocolRejectsPrivateKeyOnly() {
        Configuration configuration = Configuration.from("{"
                + "\"protocol\":\"ftp\","
                + "\"host\":\"127.0.0.1\","
                + "\"username\":\"datax\","
                + "\"privateKey\":\"/tmp/not-used.pem\","
                + "\"path\":\"/tmp\""
                + "}");

        FtpReader.Job job = new FtpReader.Job();
        job.setPluginJobConf(configuration);

        Exception e = assertThrows(Exception.class, job::init);
        assertTrue(String.valueOf(e.getMessage()).contains("ftp 协议不支持 privateKey"),
                "报错信息应明确指出 ftp 协议不支持 privateKey，实际: " + e.getMessage());
    }

    @Test
    @DisplayName("password 与 privateKey 都为空：初始化报错")
    public void testMissingBothPasswordAndPrivateKey() {
        Configuration configuration = Configuration.from("{"
                + "\"protocol\":\"sftp\","
                + "\"host\":\"127.0.0.1\","
                + "\"username\":\"datax\","
                + "\"path\":\"/tmp\""
                + "}");

        FtpReader.Job job = new FtpReader.Job();
        job.setPluginJobConf(configuration);

        Exception e = assertThrows(Exception.class, job::init);
        assertTrue(String.valueOf(e.getMessage()).contains("密码和私钥路径至少需配置一项"),
                "报错信息应提示 password 与 privateKey 至少配一项，实际: " + e.getMessage());
    }

    @Test
    @DisplayName("connectPattern 非法值：初始化报错")
    public void testIllegalConnectPattern() {
        Configuration configuration = Configuration.from("{"
                + "\"protocol\":\"ftp\","
                + "\"host\":\"127.0.0.1\","
                + "\"username\":\"datax\","
                + "\"password\":\"x\","
                + "\"connectPattern\":\"ACTIVE\","
                + "\"path\":\"/tmp\""
                + "}");

        FtpReader.Job job = new FtpReader.Job();
        job.setPluginJobConf(configuration);

        Exception e = assertThrows(Exception.class, job::init);
        assertTrue(String.valueOf(e.getMessage()).contains("不支持您配置的ftp传输模式"),
                "报错信息应提示传输模式不支持，实际: " + e.getMessage());
    }

    // --------------------------------------------------------------------- 辅助

    /**
     * 五种 DataX 类型的列定义。
     */
    private static String typedColumns() {
        return "["
                + "{\"index\":0,\"type\":\"long\"},"
                + "{\"index\":1,\"type\":\"string\"},"
                + "{\"index\":2,\"type\":\"double\"},"
                + "{\"index\":3,\"type\":\"boolean\"},"
                + "{\"index\":4,\"type\":\"date\",\"format\":\"yyyy-MM-dd\"}"
                + "]";
    }

    private static Configuration buildReaderConfig(String protocol, String host, int port,
                                                   String path, String compress, String columnsJson) {
        StringBuilder json = new StringBuilder();
        json.append("{")
                .append("\"protocol\":\"").append(protocol).append("\",")
                .append("\"host\":\"").append(host).append("\",")
                .append("\"port\":").append(port).append(",")
                .append("\"username\":\"").append(FtpTestContainers.USERNAME).append("\",")
                .append("\"password\":\"").append(FtpTestContainers.PASSWORD).append("\",")
                .append("\"timeout\":30000,")
                .append("\"connectPattern\":\"PASV\",")
                .append("\"encoding\":\"UTF-8\",")
                .append("\"fieldDelimiter\":\",\",")
                .append("\"path\":\"").append(path).append("\"");
        if (compress != null) {
            json.append(",\"compress\":\"").append(compress).append("\"");
        }
        if (columnsJson != null) {
            json.append(",\"column\":").append(columnsJson);
        }
        json.append("}");
        return Configuration.from(json.toString());
    }

    /**
     * 走一遍 Reader 的 Job/Task 生命周期，收集所有读出的 Record。
     */
    private static List<Record> read(Configuration configuration) {
        FtpReader.Job job = new FtpReader.Job();
        job.setPluginJobConf(configuration);
        job.init();
        job.prepare();

        List<Record> collected = new ArrayList<Record>();
        try {
            List<Configuration> slices = job.split(1);
            assertFalse(slices.isEmpty(), "split 应当至少产生一个 Task 配置");

            for (Configuration slice : slices) {
                FtpReader.Task task = new FtpReader.Task();
                task.setPluginJobConf(slice);
                task.setTaskPluginCollector(new FailingTaskPluginCollector());
                task.init();
                task.prepare();

                CollectingRecordSender sender = new CollectingRecordSender();
                task.startRead(sender);
                collected.addAll(sender.collected);

                task.post();
                task.destroy();
            }
        } finally {
            job.post();
            job.destroy();
        }
        return collected;
    }

    /** 把 PLAIN_ROWS 写成普通文本文件。 */
    private static void seedPlainFile(GenericContainer<?> container, String dir, String name)
            throws Exception {
        String content = String.join("\n", PLAIN_ROWS) + "\n";
        writeToContainer(container, dir, name, content.getBytes(StandardCharsets.UTF_8));
    }

    /** 把 PLAIN_ROWS 以 gzip 压缩后写入容器。 */
    private static void seedGzipFile(GenericContainer<?> container, String dir, String name)
            throws Exception {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(buffer)) {
            gzip.write((String.join("\n", PLAIN_ROWS) + "\n").getBytes(StandardCharsets.UTF_8));
        }
        writeToContainer(container, dir, name, buffer.toByteArray());
    }

    /**
     * 写文件进容器：先落到宿主临时文件再 copy 进去，避免依赖容器内的 shell 管道。
     */
    private static void writeToContainer(GenericContainer<?> container, String dir,
                                         String name, byte[] content) throws Exception {
        container.execInContainer("mkdir", "-p", dir);
        Path temp = Files.createTempFile("datax-ftp-reader-it", ".bin");
        Files.write(temp, content);
        temp.toFile().deleteOnExit();
        container.copyFileToContainer(MountableFile.forHostPath(temp), dir + "/" + name);
        // 容器内用户要能读到：ftp 侧是 root 拥有，sftp 侧被 chroot 到自己家目录
        container.execInContainer("chmod", "-R", "a+rX", dir);
    }

    // ------------------------------------------------------------------ 测试夹具

    /**
     * 收集 Reader 发出的记录。
     */
    private static final class CollectingRecordSender implements RecordSender {

        private final List<Record> collected = new ArrayList<Record>();

        @Override
        public Record createRecord() {
            return new SimpleRecord();
        }

        @Override
        public void sendToWriter(Record record) {
            collected.add(record);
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

    /**
     * 严格收集器：脏数据直接失败。
     */
    private static final class FailingTaskPluginCollector extends TaskPluginCollector {
        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
            throw new AssertionError("读取出现脏数据: " + dirtyRecord + " | " + errorMessage, t);
        }

        @Override
        public void collectMessage(String key, String value) {
        }
    }

    /**
     * 最小化的可变 Record 实现，供 Reader 逐列填充。
     */
    private static final class SimpleRecord implements Record {

        private final List<com.alibaba.datax.common.element.Column> columns =
                new ArrayList<com.alibaba.datax.common.element.Column>();
        private java.util.Map<String, String> meta;

        @Override
        public void addColumn(com.alibaba.datax.common.element.Column column) {
            columns.add(column);
        }

        @Override
        public void setColumn(int i, com.alibaba.datax.common.element.Column column) {
            while (columns.size() <= i) {
                columns.add(null);
            }
            columns.set(i, column);
        }

        @Override
        public com.alibaba.datax.common.element.Column getColumn(int i) {
            if (i < 0 || i >= columns.size()) {
                return null;
            }
            return columns.get(i);
        }

        @Override
        public String toString() {
            return columns.toString();
        }

        @Override
        public int getColumnNumber() {
            return columns.size();
        }

        @Override
        public int getByteSize() {
            int size = 0;
            for (com.alibaba.datax.common.element.Column column : columns) {
                if (column != null) {
                    size += column.getByteSize();
                }
            }
            return size;
        }

        @Override
        public int getMemorySize() {
            return getByteSize();
        }

        @Override
        public void setMeta(java.util.Map<String, String> meta) {
            this.meta = meta;
        }

        @Override
        public java.util.Map<String, String> getMeta() {
            return meta;
        }
    }
}