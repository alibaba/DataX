package com.alibaba.datax.plugin.reader.oraclereader;

import com.alibaba.datax.common.util.DriverLoaderTestSupport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.oracle.OracleContainer;

import java.io.File;
import java.sql.Connection;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Oracle Reader 驱动版本可配（DriverLoader）集成测试。
 *
 * <p>通过 Testcontainers 拉起真实 Oracle Database 23ai Free，在隔离类加载器中由 DriverLoader
 * 按 driverVersion（主版本号短名）选择 ext_libs 里的驱动并建立真实连接，断言
 * {@code getDriverVersion()} 与所选版本一致。无 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过。
 *
 * <p>仅覆盖 ojdbc8 的 19/21/23 系列（均能连 23ai 服务器）；ojdbc6 11.2 面向 10g/11.2.0.3
 * 古老服务器，无法连 23ai，不在本用例覆盖范围。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("Oracle Reader 驱动版本可配集成测试")
public class OracleReaderDriverVersionIntegrationTest {

    private static final String DEFAULT_VERSION = "19";

    @Container
    private static final OracleContainer ORACLE =
            new OracleContainer("gvenzl/oracle-free:23-slim")
                    .withStartupTimeout(Duration.ofMinutes(3));

    private static Map<String, File> candidates() throws Exception {
        return DriverLoaderTestSupport.versions(
                "19", DriverLoaderTestSupport.findJar("ojdbc8-19.33"),
                "21", DriverLoaderTestSupport.findJar("ojdbc8-21.24"),
                "23", DriverLoaderTestSupport.findJar("ojdbc8-23.26"));
    }

    private void assertConnectsWithVersion(String selectVersion, String expected) throws Exception {
        try (Connection c = DriverLoaderTestSupport.connectWithDriver(
                "oracle", "reader", DEFAULT_VERSION, candidates(), selectVersion, "Oracle",
                ORACLE.getJdbcUrl(), ORACLE.getUsername(), ORACLE.getPassword())) {
            String actual = c.getMetaData().getDriverVersion();
            assertTrue(actual.contains(expected),
                    "期望驱动版本含 [" + expected + "]，实际 [" + actual + "]");
        }
    }

    @Test
    @DisplayName("未配置 driverVersion：回退默认 19（19.33）")
    public void defaultDriverVersion() throws Exception {
        assertConnectsWithVersion(null, "19.33");
    }

    @Test
    @DisplayName("driverVersion=21：实际连接驱动为 21.24")
    public void selectDriverVersion21() throws Exception {
        assertConnectsWithVersion("21", "21.24");
    }

    @Test
    @DisplayName("driverVersion=23：实际连接驱动为 23.26")
    public void selectDriverVersion23() throws Exception {
        assertConnectsWithVersion("23", "23.26");
    }
}