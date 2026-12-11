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

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * #961 回归：path 配成根目录 "/" 时，文件名形如 "/test.txt"，
 * 其父目录是 "/" 而不是空串。
 *
 * <p>旧实现用 {@code filePath.substring(0, lastIndexOf(filePath, '/'))} 取父目录，
 * 对 "/test.txt" 得到空串：ftp 侧向服务端发送空路径的 CWD，
 * sftp 侧 jsch 的 {@code cd("")} 直接抛 {@code StringIndexOutOfBoundsException}，
 * 两条协议都无法在根目录落文件。本用例走完整 Job/Task 生命周期，
 * 断言文件真实落在服务器根目录且内容正确。</p>
 *
 * <p>夹具说明：两个容器都不做 chroot，且用例把容器内 "/" 临时置为可写
 * （一次性测试容器）。原因：vsftpd 镜像默认不 chroot，"/" 是容器真实根目录；
 * 而 OpenSSH 的 chroot 根目录强制 root 属主、登录用户不可写，
 * 带 chroot 的夹具无法端到端验证根目录写入，故 sftp 用
 * {@link FtpTestContainers#sftpNoChroot()}。</p>
 *
 * <p>本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DisplayName("FtpWriter 根目录写入回归（#961）")
public class FtpWriterRootDirIntegrationTest {

    @Container
    private static final GenericContainer<?> FTP = FtpTestContainers.ftp();

    @Container
    private static final GenericContainer<?> SFTP;

    static {
        try {
            SFTP = FtpTestContainers.sftpNoChroot();
        } catch (java.io.IOException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static int ftpPort;
    private static int sftpPort;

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

        // 容器真实根目录默认 root 属主 755，登录用户写不进；
        // 置为可写以便端到端验证「文件落在 /」（仅影响一次性测试容器）
        execInContainer(FTP, "chmod", "1777", "/");
        execInContainer(SFTP, "chmod", "1777", "/");
    }

    @AfterAll
    public void tearDown() {
        System.clearProperty("datax.home");
    }

    @Test
    @DisplayName("ftp：path=\"/\" 时文件落在根目录且内容正确")
    public void testFtpWriteFileInRootDir() throws Exception {
        Configuration configuration = buildWriterConfig(
                "ftp", ftpPort, "/", "datax_root_ftp");

        write(configuration, Arrays.asList(
                TestRecords.typedRow(961L, "RootFtp", 9.61d, true, "2024-09-06")));

        String content = readRootFile(FTP, "datax_root_ftp");
        assertTrue(content.contains("961,RootFtp,9.61,true,2024-09-06"),
                "根目录文件内容应正确，实际内容: " + content);
    }

    @Test
    @DisplayName("sftp：path=\"/\" 时文件落在根目录且内容正确")
    public void testSftpWriteFileInRootDir() throws Exception {
        Configuration configuration = buildWriterConfig(
                "sftp", sftpPort, "/", "datax_root_sftp");

        write(configuration, Arrays.asList(
                TestRecords.typedRow(962L, "RootSftp", 9.62d, false, "2024-09-07")));

        String content = readRootFile(SFTP, "datax_root_sftp");
        assertTrue(content.contains("962,RootSftp,9.62,false,2024-09-07"),
                "根目录文件内容应正确，实际内容: " + content);
    }

    // ------------------------------------------------------------------- 辅助

    private static Configuration buildWriterConfig(String protocol, int port,
                                                   String path, String fileName) {
        return Configuration.from("{"
                + "\"protocol\":\"" + protocol + "\","
                + "\"host\":\"127.0.0.1\","
                + "\"port\":" + port + ","
                + "\"username\":\"" + FtpTestContainers.USERNAME + "\","
                + "\"password\":\"" + FtpTestContainers.PASSWORD + "\","
                + "\"timeout\":30000,"
                + "\"connectPattern\":\"PASV\","
                + "\"path\":\"" + path + "\","
                + "\"fileName\":\"" + fileName + "\","
                + "\"writeMode\":\"truncate\","
                + "\"fileFormat\":\"text\","
                + "\"fieldDelimiter\":\",\","
                + "\"encoding\":\"UTF-8\""
                + "}");
    }

    /**
     * 走一遍完整的 Job/Task 生命周期：init → prepare → split → task 写入。
     */
    private static void write(Configuration configuration, List<Record> records) {
        FtpWriter.Job job = new FtpWriter.Job();
        job.setPluginJobConf(configuration);
        job.init();
        job.prepare();

        try {
            List<Configuration> slices = job.split(1);
            assertTrue(!slices.isEmpty(), "split 应当至少产生一个 Task 配置");

            for (Configuration slice : slices) {
                FtpWriter.Task task = new FtpWriter.Task();
                task.setPluginJobConf(slice);
                task.setTaskPluginCollector(TestCollectors.noDirty());
                task.init();
                task.prepare();

                RecordReceiver receiver = TestRecords.receiver(
                        new ArrayList<Record>(records));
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
     * 读取落在容器根目录的文件（split 会给文件名追加随机后缀，按前缀查找）。
     * 只在 "/" 一层找，确保文件真的落在根目录而不是别的目录。
     */
    private static String readRootFile(GenericContainer<?> container, String fileNamePrefix)
            throws Exception {
        String name = execInContainer(container, "sh", "-c",
                "find / -maxdepth 1 -type f -name '" + fileNamePrefix + "*' | head -1").trim();
        assertTrue(!name.isEmpty(),
                "容器根目录下没有找到以 " + fileNamePrefix + " 开头的文件");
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