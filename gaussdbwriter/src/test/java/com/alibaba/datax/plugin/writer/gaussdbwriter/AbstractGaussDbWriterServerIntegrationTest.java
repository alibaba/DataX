package com.alibaba.datax.plugin.writer.gaussdbwriter;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.DriverLoaderTestSupport;
import com.alibaba.datax.plugin.rdbms.testsupport.RdbmsConfigBuilder;
import com.alibaba.datax.testsupport.containers.DataxContainers;
import com.alibaba.datax.testsupport.util.Await;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;

import java.io.File;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * GaussDB Writer 服务端版本回归测试基类：对 3.x / 5.x / 7.x 三个 openGauss 服务端版本
 * 执行同一组用例（真实容器 + 插件自身 Job/Task + DriverLoader 多版本驱动选择）。
 *
 * <p>写入用例同时覆盖批量提交（batchSize=2）与 preSql（@table 占位符），
 * 并由 JDBC 查询核对五种列类型的落库值；驱动矩阵与 reader 保持一致。</p>
 */
abstract class AbstractGaussDbWriterServerIntegrationTest {

    protected static final String DEFAULT_DRIVER_VERSION = "7.0.0-og";
    protected static final String TABLE = "it_gaussdb_writer";
    protected static final List<String> COLUMNS = Arrays.asList(
            "id", "name", "score", "enabled", "created_at");
    protected static final List<String> SHIPPED_DRIVER_VERSIONS = Arrays.asList(
            "3.1.1-og", "5.1.0-og", "6.0.6-og", "7.0.0-og");

    protected abstract GenericContainer<?> container();

    @BeforeAll
    public static void pinJvmTimeZone() {
        // 与 reader 回归同口径：钉住 JVM 默认时区为 GMT+8，消除 runner 时区差异
        // （造数 java.sql.Date.valueOf 与驱动 setDate/getDate 都依赖 JVM 默认时区）。
        TimeZone.setDefault(TimeZone.getTimeZone("GMT+8"));
    }

    /** select version() 里用于识别服务端大版本的子串。 */
    protected abstract String expectedServerVersion();

    /** 与该服务端大版本配套的驱动版本（3.x -> 3.1.1-og 等）。 */
    protected abstract String matchingDriverVersion();

    protected static Map<String, File> candidates() throws Exception {
        return DriverLoaderTestSupport.versions(
                "3.1.1-og", DriverLoaderTestSupport.findJar("opengauss-jdbc-3.1.1-og"),
                "5.1.0-og", DriverLoaderTestSupport.findJar("opengauss-jdbc-5.1.0-og"),
                "6.0.6-og", DriverLoaderTestSupport.findJar("opengauss-jdbc-6.0.6-og"),
                "7.0.0-og", DriverLoaderTestSupport.findJar("opengauss-jdbc-7.0.0-og"));
    }

    protected static void setUpDataxHome() throws Exception {
        System.setProperty("datax.home", DriverLoaderTestSupport.buildPluginLayout(
                "gaussdb", "writer", DEFAULT_DRIVER_VERSION, candidates())
                .toAbsolutePath().toString());
    }

    protected static void clearDataxHome() {
        System.clearProperty("datax.home");
    }

    protected static void seed(final GenericContainer<?> container) throws Exception {
        // 等正式 server 可鉴权（entrypoint 初始化完成后还可能需要数秒才起好）
        Await.until("openGauss 正式 server 可连接", 180_000L, 1000L,
                new java.util.concurrent.Callable<Boolean>() {
                    @Override
                    public Boolean call() throws Exception {
                        try (Connection ignored = openConnection(container)) {
                            return Boolean.TRUE;
                        }
                    }
                });
        try (Connection connection = openConnection(container);
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("CREATE TABLE " + TABLE + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score DOUBLE PRECISION NOT NULL,"
                    + "enabled BOOLEAN NOT NULL,"
                    + "created_at DATE NOT NULL"
                    + ")");
        }
    }

    protected static void cleanup(GenericContainer<?> container) throws Exception {
        if (!container.isRunning()) {
            return;
        }
        try (Connection connection = openConnection(container);
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
        }
    }

    protected static Connection openConnection(GenericContainer<?> container) throws Exception {
        Class.forName("org.opengauss.Driver");
        return DriverManager.getConnection(DataxContainers.openGaussJdbcUrl(container),
                DataxContainers.OPENGAUSS_USERNAME, DataxContainers.OPENGAUSS_PASSWORD);
    }

    @Test
    @DisplayName("默认驱动 7.0.0-og 批量写入 + preSql：5 行五列类型正确落库")
    public void writesBatchRowsWithDefaultDriver() throws Exception {
        List<Record> records = new ArrayList<Record>();
        for (int i = 1; i <= 5; i++) {
            records.add(TestRecords.typedRow(i, "batch-" + i, i * 10.5d,
                    i % 2 == 1, "2024-04-0" + i));
        }

        Configuration conf = writerConf();
        writeViaPlugin(conf, records);

        try (Connection connection = openConnection(container());
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, name, score, enabled, created_at FROM "
                             + TABLE + " ORDER BY id")) {
            int expectedId = 1;
            while (rs.next()) {
                assertEquals(expectedId, rs.getLong("id"));
                assertEquals("batch-" + expectedId, rs.getString("name"));
                assertEquals(expectedId * 10.5d, rs.getDouble("score"), 0.001d);
                assertEquals(expectedId % 2 == 1, rs.getBoolean("enabled"));
                assertEquals("2024-04-0" + expectedId, rs.getDate("created_at").toString());
                expectedId++;
            }
            assertEquals(6, expectedId, "应查询到 5 行记录");
        }

        // preSql 确实被执行：再次写入同一个 id 前会先清空表，不会主键冲突
        // （Job.prepare 会把 preSql 从配置对象中移除，因此需要重新构建配置）
        writeViaPlugin(writerConf(), Arrays.asList(
                TestRecords.typedRow(9L, "again", 1.5d, false, "2024-05-09")));
        try (Connection connection = openConnection(container());
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + TABLE)) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong(1), "preSql=DELETE FROM @table 应先清空再写入");
        }
    }

    @Test
    @DisplayName("未配置 driverVersion：回退默认 7.0.0-og")
    public void defaultDriverVersionFallsBackTo700og() throws Exception {
        assertConnectsWithDriver(null, "7.0.0-og");
    }

    @Test
    @DisplayName("driverVersion 指定与服务端匹配的驱动版本：实际加载对应 candidate jar")
    public void matchingDriverVersionConnects() throws Exception {
        assertConnectsWithDriver(matchingDriverVersion(), matchingDriverVersion());
    }

    @Test
    @DisplayName("发布包携带的 3.x/5.x/6.x/7.x 驱动候选均可被 DriverLoader 加载并连接")
    public void allShippedDriverVersionsConnect() throws Exception {
        for (String version : SHIPPED_DRIVER_VERSIONS) {
            assertConnectsWithDriver(version, version);
        }
    }

    private void assertConnectsWithDriver(String selectVersion, String expectedDriverVersion)
            throws Exception {
        try (Connection connection = DriverLoaderTestSupport.connectWithDriver(
                "gaussdb", "writer", DEFAULT_DRIVER_VERSION, candidates(), selectVersion,
                "GaussDB", DataxContainers.openGaussJdbcUrl(container()),
                DataxContainers.OPENGAUSS_USERNAME, DataxContainers.OPENGAUSS_PASSWORD)) {
            String from = connection.getClass().getProtectionDomain()
                    .getCodeSource().getLocation().toString();
            assertTrue(from.contains("opengauss-jdbc-" + expectedDriverVersion),
                    "期望加载 opengauss-jdbc-" + expectedDriverVersion + "，实际: " + from);
            try (Statement statement = connection.createStatement();
                 ResultSet rs = statement.executeQuery("select version()")) {
                assertTrue(rs.next());
                String serverVersion = rs.getString(1);
                assertTrue(serverVersion.contains(expectedServerVersion()),
                        "期望服务端版本含 [" + expectedServerVersion() + "]，实际: " + serverVersion);
            }
        }
    }

    private Configuration writerConf() {
        return RdbmsConfigBuilder.writer()
                .username(DataxContainers.OPENGAUSS_USERNAME)
                .password(DataxContainers.OPENGAUSS_PASSWORD)
                .jdbcUrl(DataxContainers.openGaussJdbcUrl(container()))
                .table(TABLE)
                .columns(COLUMNS)
                .batchSize(2)
                .preSql("DELETE FROM @table")
                .build();
    }

    private static void writeViaPlugin(Configuration jobConf, List<Record> records) {
        GaussDbWriter.Job job = new GaussDbWriter.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        job.prepare();
        List<Configuration> slices = job.split(1);
        assertFalse(slices.isEmpty(), "writer split 结果不应为空");
        for (Configuration slice : slices) {
            GaussDbWriter.Task task = new GaussDbWriter.Task();
            task.setPluginJobConf(slice);
            task.setTaskPluginCollector(TestCollectors.noDirty());
            task.init();
            task.prepare();
            try {
                task.startWrite(TestRecords.receiver(records));
            } finally {
                task.post();
                task.destroy();
            }
        }
        job.post();
        job.destroy();
    }
}
