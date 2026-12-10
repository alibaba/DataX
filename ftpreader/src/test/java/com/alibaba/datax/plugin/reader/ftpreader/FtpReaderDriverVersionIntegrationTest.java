package com.alibaba.datax.plugin.reader.ftpreader;

import com.alibaba.datax.testsupport.containers.FtpTestContainers;
import com.alibaba.datax.common.util.DriverLoaderTestSupport;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FtpReader jsch 版本可配（DriverLoader）集成测试。
 *
 * <p>通过 Testcontainers 拉起真实 SFTP 服务，在隔离类加载器中由 DriverLoader 按 driverVersion
 * 选择 ext_libs 里的 jsch 并建立真实 SFTP 连接读取文件，断言实际加载的 jar 与所选版本一致。
 * 无 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过。</p>
 *
 * <p>版本断言以 {@code JSch.class} 的 codeSource 文件名为准，不用 {@code JSch.VERSION} 常量——
 * 原版 jar 的该常量可能未随版本更新。</p>
 *
 * <p>另含 #1868 回归：仅新算法的服务器（{@link FtpTestContainers#sftpModernOnly()}），
 * 默认版本（mwiede 分支）可连，原版 jsch 必然协商失败。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("FtpReader jsch 版本可配集成测试")
public class FtpReaderDriverVersionIntegrationTest {

    private static final String DEFAULT_VERSION = "2.28.9";
    private static final String HELLO_PATH = "/upload/drv_hello.txt";
    private static final String HELLO_CONTENT = "hello-jsch-driver-version";

    @Container
    private static final GenericContainer<?> SFTP;

    @Container
    private static final GenericContainer<?> SFTP_MODERN;

    static {
        try {
            SFTP = FtpTestContainers.sftp();
            SFTP_MODERN = FtpTestContainers.sftpModernOnly();
        } catch (IOException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @BeforeAll
    public static void seedFile() throws Exception {
        for (GenericContainer<?> server : new GenericContainer<?>[]{SFTP, SFTP_MODERN}) {
            server.execInContainer("sh", "-c",
                    "echo '" + HELLO_CONTENT + "' > " + FtpTestContainers.ROOT + HELLO_PATH
                            + " && chown 1001:1001 " + FtpTestContainers.ROOT + HELLO_PATH);
        }
    }

    private static Map<String, File> candidates() throws Exception {
        return DriverLoaderTestSupport.versions(
                // 默认版本用版本目录布局：jsch + BouncyCastle 随目录一起加载
                "2.28.9", new File(System.getProperty("user.dir"), "target/ext_libs/2.28.9"),
                "0.1.54", DriverLoaderTestSupport.findJar("jsch-0.1.54"),
                "0.1.55", DriverLoaderTestSupport.findJar("jsch-0.1.55"));
    }

    /** 断言隔离加载器里实际加载的 jsch 来自所选版本的 candidate jar。 */
    private static void assertJschVersion(ClassLoader cl, String expected) throws Exception {
        Class<?> jsch = cl.loadClass("com.jcraft.jsch.JSch");
        String from = jsch.getProtectionDomain().getCodeSource().getLocation().toString();
        assertTrue(from.contains("jsch-" + expected),
                "期望加载 jsch-" + expected + "，实际: " + from);
    }

    private static Object login(ClassLoader cl, GenericContainer<?> server) throws Exception {
        Class<?> h = cl.loadClass("com.alibaba.datax.plugin.reader.ftpreader.SftpHelper");
        Object helper = h.newInstance();
        h.getMethod("loginFtpServer", String.class, String.class, String.class,
                int.class, int.class, String.class, Map.class)
                .invoke(helper, server.getHost(), FtpTestContainers.USERNAME, FtpTestContainers.PASSWORD,
                        server.getMappedPort(22), 10000, "sftp", new HashMap<String, Object>());
        return helper;
    }

    private void assertReadsWithVersion(GenericContainer<?> server, String selectVersion, String expected)
            throws Exception {
        try (DriverLoaderTestSupport.PluginVersionScope scope =
                     DriverLoaderTestSupport.openPlugin("ftp", "reader", DEFAULT_VERSION, candidates(), selectVersion)) {
            ClassLoader cl = scope.loader();
            assertJschVersion(cl, expected);
            if (DEFAULT_VERSION.equals(expected)) {
                // 版本目录应随包加载 BouncyCastle（Java 8 下 curve25519/ed25519 的前提）
                Class<?> bc = cl.loadClass("org.bouncycastle.jce.provider.BouncyCastleProvider");
                assertTrue(bc.getProtectionDomain().getCodeSource().getLocation().toString().contains("bcprov"),
                        "默认版本目录应随包加载 BouncyCastle");
            }
            Object helper = login(cl, server);
            Class<?> h = helper.getClass();
            InputStream in = (InputStream) h.getMethod("getInputStream", String.class).invoke(helper, HELLO_PATH);
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            byte[] buf = new byte[256];
            int n;
            while ((n = in.read(buf)) > 0) {
                bos.write(buf, 0, n);
            }
            in.close();
            h.getMethod("logoutFtpServer").invoke(helper);
            assertEquals(HELLO_CONTENT, bos.toString("UTF-8").trim(),
                    "jsch-" + expected + " 应读到预置文件内容");
        }
    }

    @Test
    @DisplayName("未配置 driverVersion：回退默认 2.28.9 并可读取")
    public void defaultDriverVersion() throws Exception {
        assertReadsWithVersion(SFTP, null, "2.28.9");
    }

    @Test
    @DisplayName("driverVersion=0.1.54：实际加载 0.1.54 并可读取（compat 服务器）")
    public void selectDriverVersion0154() throws Exception {
        assertReadsWithVersion(SFTP, "0.1.54", "0.1.54");
    }

    @Test
    @DisplayName("driverVersion=0.1.55：实际加载 0.1.55 并可读取（compat 服务器）")
    public void selectDriverVersion0155() throws Exception {
        assertReadsWithVersion(SFTP, "0.1.55", "0.1.55");
    }

    @Test
    @DisplayName("#1868 回归：仅新算法服务器，默认版本可连，原版协商失败")
    public void modernOnlyServerRegression() throws Exception {
        // 默认版本（mwiede 分支）：支持 curve25519 / ed25519 / AES-GCM，可连
        assertReadsWithVersion(SFTP_MODERN, null, "2.28.9");

        // 原版 jsch：无共同 KEX/主机密钥算法，必然 Algorithm negotiation fail
        try (DriverLoaderTestSupport.PluginVersionScope scope =
                     DriverLoaderTestSupport.openPlugin("ftp", "reader", DEFAULT_VERSION, candidates(), "0.1.54")) {
            ClassLoader cl = scope.loader();
            assertJschVersion(cl, "0.1.54");
            InvocationTargetException ite = assertThrows(InvocationTargetException.class,
                    () -> login(cl, SFTP_MODERN));
            Throwable root = ite;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            assertTrue(String.valueOf(root.getMessage()).contains("Algorithm negotiation fail"),
                    "0.1.54 对仅新算法服务器应协商失败，实际: " + root);
        }
    }
}