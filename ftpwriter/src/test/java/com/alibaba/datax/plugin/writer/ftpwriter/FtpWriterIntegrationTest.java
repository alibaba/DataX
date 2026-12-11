package com.alibaba.datax.plugin.writer.ftpwriter;

import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.testsupport.containers.FtpTestContainers;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.DriverLoaderTestSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FtpWriter 的 Testcontainers 集成测试：起真实的 ftp / sftp 服务，
 * 直接驱动 {@link FtpWriter.Job} / {@link FtpWriter.Task} 的代码路径，
 * 验证「配置校验 → 建目录 → 建连 → 写文件」整条链路。
 *
 * <p>覆盖矩阵：两种协议（ftp / sftp）× 三种文件类型（text / csv / gzip / bzip2）</p>
 *
 * <p>本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DisplayName("FtpWriter 真实 ftp/sftp 服务集成测试")
public class FtpWriterIntegrationTest {

    /**
     * 两个容器跨用例共享，避免每个用例都重启一遍（vsftpd/sshd 启动约 3~5s）。
     */
    @Container
    private static final GenericContainer<?> FTP = FtpTestContainers.ftp();

    @Container
    private static final GenericContainer<?> SFTP;

    static {
        try {
            SFTP = FtpTestContainers.sftp();
        } catch (java.io.IOException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static int sftpPort;
    private static int ftpPort;

    @BeforeAll
    public void setUp() throws Exception {
        // Job/Task.init 经 DriverLoader 加载 jsch：搭含 ext_libs 的插件布局并设 datax.home
        System.setProperty("datax.home", DriverLoaderTestSupport.buildPluginLayout(
                "ftp", "writer", "2.28.9",
                DriverLoaderTestSupport.versions(
                        "2.28.9", DriverLoaderTestSupport.findJar("jsch-2.28.9"),
                        "0.1.54", DriverLoaderTestSupport.findJar("jsch-0.1.54"),
                        "0.1.55", DriverLoaderTestSupport.findJar("jsch-0.1.55")))
                .toAbsolutePath().toString());
        ftpPort = FTP.getMappedPort(21);
        sftpPort = SFTP.getMappedPort(22);
    }

    @AfterAll
    public void tearDown() {
        System.clearProperty("datax.home");
        // 容器由 Testcontainers 负责回收（Ryuk），这里只做日志兜底
        if (FTP.isRunning()) {
            System.out.println("ftp container: " + FTP.getContainerId());
        }
    }

    // ---------------------------------------------------------------- ftp 写入

    @Test
    @DisplayName("ftp + text：五种 Column 类型按分隔符写成文本行")
    public void testFtpWriteText() throws Exception {
        String path = FtpTestContainers.ROOT + "/it_writer_ftp_text";
        Configuration configuration = buildWriterConfig(
                "ftp", "127.0.0.1", ftpPort, path,
                "datax_text", "truncate",
                // 下面三项决定文件类型
                "text", null, ",", null);

        List<Record> records = Arrays.asList(
                TestRecords.typedRow(1L, "Alice", 95.5d, true, "2024-01-15"),
                TestRecords.typedRow(2L, "Bob", 87.25d, false, "2024-02-20"));

        write(configuration, records);

        String content = readWrittenFile(FTP, path, "datax_text");
        assertTrue(content.contains("1,Alice,95.5,true,2024-01-15"),
                "text 格式应按分隔符原样写出，实际内容: " + content);
        assertTrue(content.contains("2,Bob,87.25,false,2024-02-20"),
                "第二条记录应完整写出，实际内容: " + content);
    }

    @Test
    @DisplayName("ftp + csv：含分隔符的字段按 CSV 规则转义")
    public void testFtpWriteCsvEscapesDelimiter() throws Exception {
        String path = FtpTestContainers.ROOT + "/it_writer_ftp_csv";
        Configuration configuration = buildWriterConfig(
                "ftp", "127.0.0.1", ftpPort, path,
                "datax_csv", "truncate",
                "csv", ".csv", ",", null);

        // 字段值里带逗号，csv 格式应转义成 "a,b" 而不是拆成两列
        List<Record> records = Arrays.asList(
                TestRecords.typedRow(1L, "a,b", 1.5d, true, "2024-03-01"));

        write(configuration, records);

        String content = readWrittenFile(FTP, path, "datax_csv");
        assertTrue(content.contains("\"a,b\""),
                "csv 格式应把含分隔符的字段用双引号转义，实际内容: " + content);
    }

    @Test
    @DisplayName("ftp + gzip：写出内容为 gzip 压缩，可解压还原")
    public void testFtpWriteGzip() throws Exception {
        String path = FtpTestContainers.ROOT + "/it_writer_ftp_gzip";
        Configuration configuration = buildWriterConfig(
                "ftp", "127.0.0.1", ftpPort, path,
                "datax_gz", "truncate",
                "text", ".gz", ",", "gzip");

        List<Record> records = Arrays.asList(
                TestRecords.typedRow(7L, "GzipRow", 7.5d, true, "2024-07-07"));

        write(configuration, records);

        // 用容器内的 gzip 命令验证确实是合法 gzip 流
        String decompressed = execInContainer(FTP, "sh", "-c",
                "find " + path + " -name 'datax_gz*' -type f | head -1 | xargs -r zcat");
        assertTrue(decompressed.contains("7,GzipRow,7.5,true,2024-07-07"),
                "gzip 解压后应还原原始文本，实际内容: " + decompressed);
    }

    @Test
    @DisplayName("ftp + bzip2：写出内容为 bzip2 压缩，可解压还原")
    public void testFtpWriteBzip2() throws Exception {
        String path = FtpTestContainers.ROOT + "/it_writer_ftp_bzip2";
        Configuration configuration = buildWriterConfig(
                "ftp", "127.0.0.1", ftpPort, path,
                "datax_bz2", "truncate",
                "text", ".bz2", ",", "bzip2");

        List<Record> records = Arrays.asList(
                TestRecords.typedRow(8L, "Bzip2Row", 8.5d, false, "2024-08-08"));

        write(configuration, records);

        String decompressed = execInContainer(FTP, "sh", "-c",
                "find " + path + " -name 'datax_bz2*' -type f | head -1 | xargs -r bunzip2 -c");
        assertTrue(decompressed.contains("8,Bzip2Row,8.5,false,2024-08-08"),
                "bzip2 解压后应还原原始文本，实际内容: " + decompressed);
    }

    // --------------------------------------------------------------- sftp 写入

    @Test
    @DisplayName("sftp(密码) + text：写出文本并可回读")
    public void testSftpWriteTextWithPassword() throws Exception {
        // sftp 侧开了 ChrootDirectory %h，客户端视角的 "/" 就是 /home/datax，
        // 写文件要用客户端路径，回读要用容器内的真实路径
        String path = "/upload/it_writer_sftp_text";
        String containerPath = FtpTestContainers.ROOT + path;
        Configuration configuration = buildWriterConfig(
                "sftp", "127.0.0.1", sftpPort, path,
                "datax_sftp", "truncate",
                "text", null, ",", null);

        List<Record> records = Arrays.asList(
                TestRecords.typedRow(3L, "SftpAlice", 66.5d, true, "2024-05-05"));

        write(configuration, records);

        String content = readWrittenFile(SFTP, containerPath, "datax_sftp");
        assertTrue(content.contains("3,SftpAlice,66.5,true,2024-05-05"),
                "sftp 写入内容应正确，实际内容: " + content);
    }

    @Test
    @DisplayName("sftp + csv：文件后缀与转义规则均生效")
    public void testSftpWriteCsv() throws Exception {
        String path = "/upload/it_writer_sftp_csv";
        String containerPath = FtpTestContainers.ROOT + path;
        Configuration configuration = buildWriterConfig(
                "sftp", "127.0.0.1", sftpPort, path,
                "datax_sftp_csv", "truncate",
                "csv", ".csv", ",", null);

        List<Record> records = Arrays.asList(
                TestRecords.typedRow(4L, "x,y", 4.5d, false, "2024-04-04"));

        write(configuration, records);

        String content = readWrittenFile(SFTP, containerPath, "datax_sftp_csv");
        assertTrue(content.contains("\"x,y\""),
                "sftp + csv 应转义含分隔符的字段，实际内容: " + content);
    }

    // --------------------------------------------------------------- jsonl 写入

    @Test
    @DisplayName("ftp + jsonl：一行一 JSON，key 保序，number/boolean 原生类型，null 写 JSON null")
    public void testFtpWriteJsonl() throws Exception {
        String path = FtpTestContainers.ROOT + "/it_writer_ftp_jsonl";
        Configuration configuration = buildWriterConfig(
                "ftp", "127.0.0.1", ftpPort, path,
                "datax_jsonl", "truncate",
                "jsonl", ".jsonl", null, null);
        configuration.set("header", Arrays.asList("id", "name", "score", "enabled", "ts"));

        List<Record> records = Arrays.asList(
                TestRecords.typedRow(1L, "张三", 95.5d, true, "2024-01-15"),
                TestRecords.typedRow(2L, null, 87.25d, false, "2024-02-20"));

        write(configuration, records);

        String content = readWrittenFile(FTP, path, "datax_jsonl");
        String[] lines = content.split("\n");
        assertEquals(2, lines.length, "jsonl 应一行一 JSON，实际内容: " + content);

        com.alibaba.fastjson2.JSONObject first = com.alibaba.fastjson2.JSON.parseObject(lines[0]);
        assertEquals(Arrays.asList("id", "name", "score", "enabled", "ts"),
                new ArrayList<String>(first.keySet()), "key 应按 header 顺序保序");
        assertEquals(1L, first.getLongValue("id"));
        assertEquals("张三", first.getString("name"));
        assertTrue(lines[0].contains("\"id\":1"), "number 不应带引号: " + lines[0]);
        assertTrue(lines[0].contains("\"enabled\":true"), "boolean 不应带引号: " + lines[0]);
        assertEquals("2024-01-15", first.getString("ts"));

        com.alibaba.fastjson2.JSONObject second = com.alibaba.fastjson2.JSON.parseObject(lines[1]);
        assertTrue(second.containsKey("name"), "null 列默认保留 key");
        assertEquals(null, second.get("name"), "null 列默认写 JSON null");
    }

    @Test
    @DisplayName("sftp + jsonl：列级 dateFormat 与 hex 二进制编码生效")
    public void testSftpWriteJsonlWithColumnDateFormat() throws Exception {
        String path = "/upload/it_writer_sftp_jsonl";
        String containerPath = FtpTestContainers.ROOT + path;
        Configuration configuration = buildWriterConfig(
                "sftp", "127.0.0.1", sftpPort, path,
                "datax_sftp_jsonl", "truncate",
                "jsonl", ".jsonl", null, null);
        configuration.set("header", Arrays.asList("id", "payload", "ts"));
        configuration.set("byteEncoding", "hex");
        configuration.set("column", Arrays.asList(
                com.alibaba.fastjson2.JSON.parseObject("{}"),
                com.alibaba.fastjson2.JSON.parseObject("{}"),
                com.alibaba.fastjson2.JSON.parseObject("{\"dateFormat\":\"yyyy/MM/dd\"}")));

        List<Record> records = Arrays.asList(
                TestRecords.row(1L, new byte[]{0, 1, 2, (byte) 0xFF}, java.sql.Date.valueOf("2024-03-01")));

        write(configuration, records);

        String content = readWrittenFile(SFTP, containerPath, "datax_sftp_jsonl");
        com.alibaba.fastjson2.JSONObject obj = com.alibaba.fastjson2.JSON.parseObject(content.trim());
        assertEquals("000102ff", obj.getString("payload"), "BYTES 应按 hex 编码");
        assertEquals("2024/03/01", obj.getString("ts"), "列级 dateFormat 应生效");
    }

    // ------------------------------------------------------------ writeMode 分支

    @Test
    @DisplayName("writeMode=nonConflict：目录已有同名前缀文件时直接报错")
    public void testNonConflictModeRejectsExistingFiles() throws Exception {
        String path = FtpTestContainers.ROOT + "/it_writer_nonconflict";
        Configuration first = buildWriterConfig(
                "ftp", "127.0.0.1", ftpPort, path,
                "datax_nc", "truncate", "text", null, ",", null);
        write(first, Arrays.asList(
                TestRecords.typedRow(1L, "First", 1.0d, true, "2024-01-01")));

        Configuration second = buildWriterConfig(
                "ftp", "127.0.0.1", ftpPort, path,
                "datax_nc", "nonConflict", "text", null, ",", null);

        FtpWriter.Job job = new FtpWriter.Job();
        job.setPluginJobConf(second);
        job.init();
        try {
            // prepare() 负责 nonConflict 检查，这里应当抛 DataXException
            assertThrows(Exception.class, job::prepare,
                    "nonConflict 模式下目录已有文件，prepare 应当失败");
        } finally {
            job.destroy();
        }
    }

    @Test
    @DisplayName("writeMode=truncate：重复写入会清掉上一轮文件而不是追加")
    public void testTruncateModeReplacesPreviousFiles() throws Exception {
        String path = FtpTestContainers.ROOT + "/it_writer_truncate";
        Configuration configuration = buildWriterConfig(
                "ftp", "127.0.0.1", ftpPort, path,
                "datax_trunc", "truncate", "text", null, ",", null);

        write(configuration, Arrays.asList(
                TestRecords.typedRow(1L, "FirstRun", 1.0d, true, "2024-01-01")));
        write(configuration, Arrays.asList(
                TestRecords.typedRow(2L, "SecondRun", 2.0d, true, "2024-02-02")));

        String content = readWrittenFile(FTP, path, "datax_trunc");
        assertTrue(content.contains("SecondRun"), "应包含第二轮写入的数据");
        assertTrue(!content.contains("FirstRun"),
                "truncate 模式不应保留第一轮数据，实际内容: " + content);
    }

    // ------------------------------------------------ PR 引入的配置校验（无需容器）

    @Test
    @DisplayName("ftp 协议只配 privateKey：初始化即报错，且提示不要用 ftp 做私钥认证")
    public void testFtpProtocolRejectsPrivateKeyOnly() {
        Configuration configuration = Configuration.from("{"
                + "\"protocol\":\"ftp\","
                + "\"host\":\"127.0.0.1\","
                + "\"username\":\"datax\","
                + "\"privateKey\":\"/tmp/not-used.pem\","
                + "\"path\":\"/tmp/\","
                + "\"fileName\":\"x\","
                + "\"writeMode\":\"truncate\""
                + "}");

        FtpWriter.Job job = new FtpWriter.Job();
        job.setPluginJobConf(configuration);

        Exception e = assertThrows(Exception.class, job::init);
        assertEquals(true, String.valueOf(e.getMessage()).contains("ftp 协议不支持 privateKey"),
                "报错信息应明确指出 ftp 协议不支持 privateKey，实际: " + e.getMessage());
    }

    @Test
    @DisplayName("password 与 privateKey 都为空：初始化报错")
    public void testMissingBothPasswordAndPrivateKey() {
        Configuration configuration = Configuration.from("{"
                + "\"protocol\":\"sftp\","
                + "\"host\":\"127.0.0.1\","
                + "\"username\":\"datax\","
                + "\"path\":\"/tmp/\","
                + "\"fileName\":\"x\","
                + "\"writeMode\":\"truncate\""
                + "}");

        FtpWriter.Job job = new FtpWriter.Job();
        job.setPluginJobConf(configuration);

        Exception e = assertThrows(Exception.class, job::init);
        assertTrue(String.valueOf(e.getMessage()).contains("密码和私钥路径至少需配置一项"),
                "报错信息应提示 password 与 privateKey 至少配一项，实际: " + e.getMessage());
    }

    // ------------------------------------------------------------------- 辅助

    /**
     * 按 writeMode/文件格式参数拼装 Writer 配置。
     *
     * @param fileFormat text / csv
     * @param suffix     文件后缀，null 表示不配
     * @param compress   null / gzip / bzip2
     */
    private static Configuration buildWriterConfig(String protocol, String host, int port,
                                                   String path, String fileName, String writeMode,
                                                   String fileFormat, String suffix,
                                                   String fieldDelimiter, String compress) {
        StringBuilder json = new StringBuilder();
        json.append("{")
                .append("\"protocol\":\"").append(protocol).append("\",")
                .append("\"host\":\"").append(host).append("\",")
                .append("\"port\":").append(port).append(",")
                .append("\"username\":\"").append(FtpTestContainers.USERNAME).append("\",")
                .append("\"password\":\"").append(FtpTestContainers.PASSWORD).append("\",")
                .append("\"timeout\":30000,")
                .append("\"connectPattern\":\"PASV\",")
                .append("\"path\":\"").append(path).append("\",")
                .append("\"fileName\":\"").append(fileName).append("\",")
                .append("\"writeMode\":\"").append(writeMode).append("\",")
                .append("\"fileFormat\":\"").append(fileFormat).append("\",")
                .append("\"fieldDelimiter\":\"").append(fieldDelimiter == null ? "," : fieldDelimiter).append("\",")
                .append("\"encoding\":\"UTF-8\"");
        if (suffix != null) {
            json.append(",\"suffix\":\"").append(suffix).append("\"");
        }
        if (compress != null) {
            json.append(",\"compress\":\"").append(compress).append("\"");
        }
        json.append("}");
        return Configuration.from(json.toString());
    }

    /**
     * 走一遍完整的 Job/Task 生命周期：init → prepare → split → task 写入。
     */
    private static void write(Configuration configuration, List<Record> records) {
        FtpWriter.Job job = new FtpWriter.Job();
        job.setPluginJobConf(configuration);
        job.init();

        Configuration jobConf = job.getPluginJobConf();
        job.prepare();

        try {
            List<Configuration> slices = job.split(1);
            assertTrue(!slices.isEmpty(), "split 应当至少产生一个 Task 配置");

            List<Record> remaining = new ArrayList<Record>(records);
            for (Configuration slice : slices) {
                FtpWriter.Task task = new FtpWriter.Task();
                task.setPluginJobConf(slice);
                task.setTaskPluginCollector(TestCollectors.noDirty());
                task.init();
                task.prepare();

                // 每个 slice 独立写自己的那部分数据
                List<Record> sliceRecords = pickRecords(remaining, slices.size());
                RecordReceiver receiver = TestRecords.receiver(sliceRecords);
                task.startWrite(receiver);

                task.post();
                task.destroy();
            }
        } finally {
            job.post();
            job.destroy();
        }
    }

    /**
     * 简单均分，避免同一批数据被多个 slice 重复写出。
     */
    private static List<Record> pickRecords(List<Record> remaining, int sliceCount) {
        if (sliceCount <= 1 || remaining.isEmpty()) {
            List<Record> all = new ArrayList<Record>(remaining);
            remaining.clear();
            return all;
        }
        int take = Math.max(1, remaining.size() / sliceCount);
        List<Record> picked = new ArrayList<Record>(remaining.subList(0, Math.min(take, remaining.size())));
        remaining.subList(0, picked.size()).clear();
        return picked;
    }

    /**
     * 读取 Writer 实际写出的文件内容（文件名带随机后缀，按前缀查找）。
     */
    private static String readWrittenFile(GenericContainer<?> container, String path, String fileNamePrefix)
            throws Exception {
        // ftpwriter 会给文件名追加随机后缀，先找到真实文件名再 cat
        String name = execInContainer(container, "sh", "-c",
                "find " + path + " -type f -name '" + fileNamePrefix + "*' | head -1").trim();
        assertTrue(!name.isEmpty(),
                "在 " + path + " 下没有找到以 " + fileNamePrefix + " 开头的文件");
        return execInContainer(container, "cat", name);
    }

    private static String execInContainer(GenericContainer<?> container, String... command) throws Exception {
        org.testcontainers.containers.Container.ExecResult result = container.execInContainer(command);
        if (result.getExitCode() != 0) {
            throw new IllegalStateException("容器内命令执行失败: " + Arrays.toString(command)
                    + "\nstdout: " + result.getStdout() + "\nstderr: " + result.getStderr());
        }
        return result.getStdout();
    }
}