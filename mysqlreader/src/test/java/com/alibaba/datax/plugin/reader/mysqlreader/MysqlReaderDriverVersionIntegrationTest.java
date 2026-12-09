package com.alibaba.datax.plugin.reader.mysqlreader;

import com.alibaba.datax.plugin.rdbms.util.DriverLoaderTestSupport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.File;
import java.sql.Connection;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MySQL Reader 驱动版本可配（DriverLoader）集成测试。
 *
 * <p>通过 Testcontainers 拉起真实 MySQL，在隔离类加载器中由 DriverLoader 按 driverVersion
 * 选择 ext_libs 里的驱动并建立真实连接，断言 {@code getDriverVersion()} 与所选版本一致。
 * 无 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("MySQL Reader 驱动版本可配集成测试")
public class MysqlReaderDriverVersionIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";
    private static final String DEFAULT_VERSION = "5.1.49";

    @Container
    private static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.0.36")
            .withDatabaseName(DATABASE)
            .withUsername(USERNAME)
            .withPassword(PASSWORD)
            .withCommand("--character-set-server=utf8mb4",
                    "--default-authentication-plugin=mysql_native_password")
            .withUrlParam("useSSL", "false")
            .withUrlParam("allowPublicKeyRetrieval", "true")
            .withUrlParam("serverTimezone", "UTC")
            .withUrlParam("characterEncoding", "utf8")
            .withUrlParam("socketTimeout", "60000")
            .withUrlParam("connectTimeout", "30000");

    private static Map<String, File> candidates() throws Exception {
        return DriverLoaderTestSupport.versions(
                "5.1.49", DriverLoaderTestSupport.findJar("mysql-connector-java-5.1.49"),
                "8.0.33", DriverLoaderTestSupport.findJar("mysql-connector-j-8.0.33"),
                "8.4.0", DriverLoaderTestSupport.findJar("mysql-connector-j-8.4.0"));
    }

    private void assertConnectsWithVersion(String selectVersion, String expected) throws Exception {
        try (Connection c = DriverLoaderTestSupport.connectWithDriver(
                "mysql", "reader", DEFAULT_VERSION, candidates(), selectVersion, "MySql",
                MYSQL.getJdbcUrl(), USERNAME, PASSWORD)) {
            String actual = c.getMetaData().getDriverVersion();
            assertTrue(actual.contains(expected),
                    "期望驱动版本含 [" + expected + "]，实际 [" + actual + "]");
        }
    }

    @Test
    @DisplayName("未配置 driverVersion：回退默认 5.1.49")
    public void defaultDriverVersion() throws Exception {
        assertConnectsWithVersion(null, "5.1.49");
    }

    @Test
    @DisplayName("driverVersion=8.0.33：实际连接驱动为 8.0.33")
    public void selectDriverVersion8033() throws Exception {
        assertConnectsWithVersion("8.0.33", "8.0.33");
    }

    @Test
    @DisplayName("driverVersion=8.4.0：实际连接驱动为 8.4.0")
    public void selectDriverVersion840() throws Exception {
        assertConnectsWithVersion("8.4.0", "8.4.0");
    }
}