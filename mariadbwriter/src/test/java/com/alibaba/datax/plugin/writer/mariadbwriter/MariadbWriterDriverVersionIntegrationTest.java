package com.alibaba.datax.plugin.writer.mariadbwriter;

import com.alibaba.datax.common.util.DriverLoaderTestSupport;
import com.alibaba.datax.testsupport.containers.DataxContainers;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MariaDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.File;
import java.sql.Connection;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MariaDB Writer 驱动版本可配（DriverLoader）集成测试。
 * 在隔离类加载器中由 DriverLoader 按 driverVersion 选择 mariadb-java-client
 * 并建立真实连接，断言 getDriverVersion() 与所选版本一致。无 Docker 时自动跳过。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("MariaDB Writer 驱动版本可配集成测试")
public class MariadbWriterDriverVersionIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String DEFAULT_VERSION = "3.5.11";

    @Container
    private static final MariaDBContainer<?> MARIADB = DataxContainers.mariadb(DATABASE);

    private static Map<String, File> candidates() throws Exception {
        return DriverLoaderTestSupport.versions(
                "1.8.0", DriverLoaderTestSupport.findJar("mariadb-java-client-1.8.0"),
                "2.7.15", DriverLoaderTestSupport.findJar("mariadb-java-client-2.7.15"),
                "3.0.11", DriverLoaderTestSupport.findJar("mariadb-java-client-3.0.11"),
                "3.5.11", DriverLoaderTestSupport.findJar("mariadb-java-client-3.5.11"));
    }

    private void assertConnectsWithVersion(String selectVersion, String expected) throws Exception {
        try (Connection c = DriverLoaderTestSupport.connectWithDriver(
                "mariadb", "writer", DEFAULT_VERSION, candidates(), selectVersion, "MariaDB",
                MARIADB.getJdbcUrl(), DataxContainers.USERNAME, DataxContainers.PASSWORD)) {
            String actual = c.getMetaData().getDriverVersion();
            assertTrue(actual.contains(expected),
                    "期望驱动版本含 [" + expected + "]，实际 [" + actual + "]");
        }
    }

    @Test
    @DisplayName("未配置 driverVersion：回退默认 3.5.11")
    public void defaultDriverVersion() throws Exception {
        assertConnectsWithVersion(null, "3.5.11");
    }

    @Test
    @DisplayName("driverVersion=1.8.0：实际连接驱动为 1.8.0")
    public void selectDriverVersion180() throws Exception {
        assertConnectsWithVersion("1.8.0", "1.8.0");
    }

    @Test
    @DisplayName("driverVersion=2.7.15：实际连接驱动为 2.7.15")
    public void selectDriverVersion2715() throws Exception {
        assertConnectsWithVersion("2.7.15", "2.7.15");
    }

    @Test
    @DisplayName("driverVersion=3.0.11：实际连接驱动为 3.0.11")
    public void selectDriverVersion3011() throws Exception {
        assertConnectsWithVersion("3.0.11", "3.0.11");
    }
}