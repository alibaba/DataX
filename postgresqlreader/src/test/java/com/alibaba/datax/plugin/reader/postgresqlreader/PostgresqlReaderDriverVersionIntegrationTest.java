package com.alibaba.datax.plugin.reader.postgresqlreader;

import com.alibaba.datax.plugin.rdbms.util.DriverLoaderTestSupport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.File;
import java.sql.Connection;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PostgreSQL Reader 驱动版本可配（DriverLoader）集成测试。
 * 在隔离类加载器中由 DriverLoader 按 driverVersion 选择驱动并建立真实连接，
 * 断言 {@code getDriverVersion()} 与所选版本一致。无 Docker 时自动跳过。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("PostgreSQL Reader 驱动版本可配集成测试")
public class PostgresqlReaderDriverVersionIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";
    private static final String DEFAULT_VERSION = "42.3.3";

    @Container
    private static final PostgreSQLContainer<?> POSTGRESQL = new PostgreSQLContainer<>("postgres:14.15")
            .withDatabaseName(DATABASE)
            .withUsername(USERNAME)
            .withPassword(PASSWORD);

    private static Map<String, File> candidates() throws Exception {
        return DriverLoaderTestSupport.versions(
                "42.3.3", DriverLoaderTestSupport.findJar("postgresql-42.3.3"),
                "42.7.12", DriverLoaderTestSupport.findJar("postgresql-42.7.12"));
    }

    private void assertConnectsWithVersion(String selectVersion, String expected) throws Exception {
        try (Connection c = DriverLoaderTestSupport.connectWithDriver(
                "postgresql", "reader", DEFAULT_VERSION, candidates(), selectVersion, "PostgreSQL",
                POSTGRESQL.getJdbcUrl(), USERNAME, PASSWORD)) {
            String actual = c.getMetaData().getDriverVersion();
            assertTrue(actual.contains(expected),
                    "期望驱动版本含 [" + expected + "]，实际 [" + actual + "]");
        }
    }

    @Test
    @DisplayName("未配置 driverVersion：回退默认 42.3.3")
    public void defaultDriverVersion() throws Exception {
        assertConnectsWithVersion(null, "42.3.3");
    }

    @Test
    @DisplayName("driverVersion=42.7.12：实际连接驱动为 42.7.12")
    public void selectDriverVersion427() throws Exception {
        assertConnectsWithVersion("42.7.12", "42.7.12");
    }
}