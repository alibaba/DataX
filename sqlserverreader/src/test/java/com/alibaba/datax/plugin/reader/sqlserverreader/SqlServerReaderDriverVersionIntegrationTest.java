package com.alibaba.datax.plugin.reader.sqlserverreader;

import com.alibaba.datax.common.util.DriverLoaderTestSupport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MSSQLServerContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.File;
import java.sql.Connection;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SQL Server Reader 驱动版本可配（DriverLoader）集成测试。
 *
 * <p>通过 Testcontainers 拉起真实 SQL Server，在隔离类加载器中由 DriverLoader 按 driverVersion
 * 选择 ext_libs 里的驱动并建立真实连接，断言 {@code getDriverVersion()} 与所选版本一致。
 * 无 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("SQL Server Reader 驱动版本可配集成测试")
public class SqlServerReaderDriverVersionIntegrationTest {

    private static final String USERNAME = "sa";
    private static final String DEFAULT_VERSION = "12.10.2";

    @Container
    private static final MSSQLServerContainer<?> MSSQL =
            new MSSQLServerContainer<>("mcr.microsoft.com/mssql/server:2019-latest");

    private static Map<String, File> candidates() throws Exception {
        return DriverLoaderTestSupport.versions(
                "9.4.1", DriverLoaderTestSupport.findJar("mssql-jdbc-9.4.1"),
                "12.10.2", DriverLoaderTestSupport.findJar("mssql-jdbc-12.10.2"));
    }

    private void assertConnectsWithVersion(String selectVersion, String expected) throws Exception {
        try (Connection c = DriverLoaderTestSupport.connectWithDriver(
                "sqlserver", "reader", DEFAULT_VERSION, candidates(), selectVersion, "SQLServer",
                MSSQL.getJdbcUrl(), USERNAME, MSSQL.getPassword())) {
            String actual = c.getMetaData().getDriverVersion();
            assertTrue(actual.contains(expected),
                    "期望驱动版本含 [" + expected + "]，实际 [" + actual + "]");
        }
    }

    @Test
    @DisplayName("未配置 driverVersion：回退默认 12.10.2")
    public void defaultDriverVersion() throws Exception {
        assertConnectsWithVersion(null, "12.10.2");
    }

    @Test
    @DisplayName("driverVersion=9.4.1：实际连接驱动为 9.4.1")
    public void selectDriverVersion941() throws Exception {
        assertConnectsWithVersion("9.4.1", "9.4.1");
    }
}