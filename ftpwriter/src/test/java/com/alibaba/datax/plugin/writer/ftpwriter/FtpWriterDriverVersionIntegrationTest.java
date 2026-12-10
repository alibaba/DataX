package com.alibaba.datax.plugin.writer.ftpwriter;

import com.alibaba.datax.testsupport.containers.FtpTestContainers;
import com.alibaba.datax.common.util.DriverLoaderTestSupport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FtpWriter jsch 版本可配（DriverLoader）集成测试。
 *
 * <p>通过 Testcontainers 拉起真实 SFTP 服务（compat 夹具，全部内置 jsch 版本均可协商），
 * 在隔离类加载器中由 DriverLoader 按 driverVersion 选择 ext_libs 里的 jsch，
 * 建立真实 SFTP 连接写出文件并回读服务器侧内容，断言实际加载的 jar 与所选版本一致。
 * 无 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过。</p>
 *
 * <p>版本断言以 {@code JSch.class} 的 codeSource 文件名为准，不用 {@code JSch.VERSION} 常量——
 * 原版 jar 的该常量可能未随版本更新。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("FtpWriter jsch 版本可配集成测试")
public class FtpWriterDriverVersionIntegrationTest {

    private static final String DEFAULT_VERSION = "2.28.9";

    @Container
    private static final GenericContainer<?> SFTP;

    static {
        try {
            SFTP = FtpTestContainers.sftp();
        } catch (IOException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static Map<String, File> candidates() throws Exception {
        return DriverLoaderTestSupport.versions(
                // 默认版本用版本目录布局：jsch + BouncyCastle 随目录一起加载
                "2.28.9", new File(System.getProperty("user.dir"), "target/ext_libs/2.28.9"),
                "0.1.54", DriverLoaderTestSupport.findJar("jsch-0.1.54"),
                "0.1.55", DriverLoaderTestSupport.findJar("jsch-0.1.55"));
    }

    private void assertWritesWithVersion(String selectVersion, String expected) throws Exception {
        try (DriverLoaderTestSupport.PluginVersionScope scope =
                     DriverLoaderTestSupport.openPlugin("ftp", "writer", DEFAULT_VERSION, candidates(), selectVersion)) {
            ClassLoader cl = scope.loader();
            Class<?> jsch = cl.loadClass("com.jcraft.jsch.JSch");
            String from = jsch.getProtectionDomain().getCodeSource().getLocation().toString();
            assertTrue(from.contains("jsch-" + expected),
                    "期望加载 jsch-" + expected + "，实际: " + from);
            if (DEFAULT_VERSION.equals(expected)) {
                // 版本目录应随包加载 BouncyCastle（Java 8 下 curve25519/ed25519 的前提）
                Class<?> bc = cl.loadClass("org.bouncycastle.jce.provider.BouncyCastleProvider");
                assertTrue(bc.getProtectionDomain().getCodeSource().getLocation().toString().contains("bcprov"),
                        "默认版本目录应随包加载 BouncyCastle");
            }

            Class<?> h = cl.loadClass("com.alibaba.datax.plugin.writer.ftpwriter.util.SftpHelperImpl");
            Object helper = h.newInstance();
            h.getMethod("loginFtpServer", String.class, String.class, String.class,
                    int.class, int.class, Map.class)
                    .invoke(helper, SFTP.getHost(), FtpTestContainers.USERNAME, FtpTestContainers.PASSWORD,
                            SFTP.getMappedPort(22), 10000, new HashMap<String, Object>());

            // 每个版本写独立文件（getOutputStream 是 APPEND 模式，避免跨用例追加）
            String fileName = "drv_out_" + expected + ".txt";
            String payload = "written-by-jsch-" + expected;
            OutputStream out = (OutputStream) h.getMethod("getOutputStream", String.class)
                    .invoke(helper, "/upload/" + fileName);
            out.write(payload.getBytes("UTF-8"));
            out.close();
            h.getMethod("logoutFtpServer").invoke(helper);

            String content = FtpTestContainers.readFile(SFTP, FtpTestContainers.ROOT + "/upload/" + fileName);
            assertTrue(content.contains(payload),
                    "jsch-" + expected + " 写出的内容应落到服务器，实际: " + content);
        }
    }

    @Test
    @DisplayName("未配置 driverVersion：回退默认 2.28.9 并可写出")
    public void defaultDriverVersion() throws Exception {
        assertWritesWithVersion(null, "2.28.9");
    }

    @Test
    @DisplayName("driverVersion=0.1.54：实际加载 0.1.54 并可写出")
    public void selectDriverVersion0154() throws Exception {
        assertWritesWithVersion("0.1.54", "0.1.54");
    }

    @Test
    @DisplayName("driverVersion=0.1.55：实际加载 0.1.55 并可写出")
    public void selectDriverVersion0155() throws Exception {
        assertWritesWithVersion("0.1.55", "0.1.55");
    }
}