package com.alibaba.datax.testsupport.containers;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 容器夹具自身的免 Docker 单元测试：只验证「构造与配置」阶段可观察的契约
 * （镜像钉版本、url 参数表、sshd 配置内容、容量解析），<b>不实例化容器对象</b>——
 * Testcontainers 的构造器会触发镜像解析（需要 Docker daemon）。
 * 真实连通性由各插件的集成测试在有 Docker 的环境覆盖。
 */
@DisplayName("datax-test-support 容器夹具")
class ContainerFixturesTest {

    // ===== 镜像钉版本（读常量，不构造容器） =====

    @Test
    @DisplayName("MySQL/PG 镜像钉补丁版本，账号常量对外可见")
    void databaseImagesPinned() {
        assertEquals("mysql:8.0.36", DataxContainers.MYSQL_IMAGE);
        assertEquals("postgres:14.15", DataxContainers.POSTGRESQL_IMAGE);
        assertEquals("datax", DataxContainers.USERNAME);
        assertFalse(DataxContainers.PASSWORD.isEmpty());
    }

    @Test
    @DisplayName("Doris 镜像钉补丁版本，BE 固定端口与全随机端口错开")
    void dorisImagePinned() {
        assertEquals("apache/doris:all-in-one-4.1.5", DorisContainer.IMAGE);
        assertEquals(8041, Integer.getInteger("datax.doris.port.be.http.writer", 8041));
        assertNotEquals(DorisContainer.BE_HTTP_CONTAINER_PORT, DorisContainer.BE_HTTP_PORT);
    }

    @Test
    @DisplayName("FTP/SFTP 镜像钉 digest（上游只有浮动 tag，防算法漂移）")
    void ftpImagesPinnedByDigest() throws Exception {
        assertTrue(readStaticString(FtpTestContainers.class, "FTP_IMAGE").contains("@sha256:"));
        assertTrue(readStaticString(FtpTestContainers.class, "SFTP_IMAGE").contains("@sha256:"));
    }

    private static String readStaticString(Class<?> clazz, String fieldName) throws Exception {
        Field field = clazz.getDeclaredField(fieldName);
        field.setAccessible(true);
        return (String) field.get(null);
    }

    // ===== DorisContainer 容量解析 =====

    @Test
    @DisplayName("容量解析：正数/零/空/非法字符串")
    void dorisCapacityParsing() {
        assertTrue(DorisContainer.parseCapacity("117.809 GB") > 0L);
        assertTrue(DorisContainer.parseCapacity("1.000 TB") > 0L);
        assertEquals(0L, DorisContainer.parseCapacity("0.000 "));
        assertEquals(0L, DorisContainer.parseCapacity(null));
        assertEquals(0L, DorisContainer.parseCapacity(""));
        assertEquals(0L, DorisContainer.parseCapacity("GB"));
        assertEquals(0L, DorisContainer.parseCapacity("."));
    }

    // ===== FtpTestContainers sshd 配置 =====

    @Test
    @DisplayName("sshd compat 配置：legacy 算法齐全，chroot 开关生效")
    void sshdCompatConfig() throws IOException {
        Path withChroot = FtpTestContainers.writeSshdCompatConfig(true);
        String compat = new String(Files.readAllBytes(withChroot), StandardCharsets.UTF_8);
        assertTrue(compat.contains("ChrootDirectory %h"));
        assertTrue(compat.contains("diffie-hellman-group14-sha1"));
        assertTrue(compat.contains("+ssh-rsa"));
        assertTrue(compat.contains("internal-sftp"));

        Path noChroot = FtpTestContainers.writeSshdCompatConfig(false);
        String noChrootContent = new String(Files.readAllBytes(noChroot), StandardCharsets.UTF_8);
        assertFalse(noChrootContent.contains("ChrootDirectory"));
        assertTrue(noChrootContent.contains("diffie-hellman-group14-sha1"));
    }

    @Test
    @DisplayName("sshd modern-only 配置：无 legacy 算法（#1868 反向夹具）")
    void sshdModernOnlyConfig() throws IOException {
        Path modern = FtpTestContainers.writeModernOnlyConfig();
        String content = new String(Files.readAllBytes(modern), StandardCharsets.UTF_8);
        assertFalse(content.contains("diffie-hellman-group14-sha1"));
        assertFalse(content.contains("+ssh-rsa"));
        assertTrue(content.contains("curve25519-sha256"));
        assertTrue(content.contains("chacha20-poly1305@openssh.com"));
    }
}