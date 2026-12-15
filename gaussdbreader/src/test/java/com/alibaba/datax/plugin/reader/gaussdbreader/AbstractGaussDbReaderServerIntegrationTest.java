package com.alibaba.datax.plugin.reader.gaussdbreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.testdoubles.TestCollectors;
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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * GaussDB Reader 服务端版本回归测试基类：对 3.x / 5.x / 7.x 三个 openGauss 服务端版本
 * 执行同一组用例（真实容器 + 插件自身 Job/Task + DriverLoader 多版本驱动选择）。
 *
 * <p>默认驱动为 7.0.0-og（与 plugin.json 一致）；每个服务端版本同时验证与其对应的
 * -og 驱动候选可加载、可建连，以及发布包携带的全部 4 个驱动版本（3.x/5.x/6.x/7.x）
 * 在隔离类加载器中都能被 DriverLoader 选中并连接成功。</p>
 */
abstract class AbstractGaussDbReaderServerIntegrationTest {

    protected static final String DEFAULT_DRIVER_VERSION = "7.0.0-og";
    protected static final String TABLE = "it_gaussdb_reader";
    protected static final List<String> COLUMNS = Arrays.asList(
            "id", "name", "score", "enabled", "created_at");
    protected static final List<String> SHIPPED_DRIVER_VERSIONS = Arrays.asList(
            "3.1.1-og", "5.1.0-og", "6.0.6-og", "7.0.0-og");

    protected abstract GenericContainer<?> container();

    @BeforeAll
    public static void pinJvmTimeZone() {
        // openGauss 驱动按 JVM 默认时区把 DATE/TIMESTAMP 解析为当地零点 epoch，
        // 而 DateColumn.asString 固定按 GMT+8 渲染（ColumnCast.DateCast）。
        // CI runner 时区是 UTC，不钉住会把 2024-01-15 渲染成 2024-01-15 08:00:00；
        // 统一钉 GMT+8，保证任何 runner 上断言值一致（父类 @BeforeAll 先于子类执行）。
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
                "gaussdb", "reader", DEFAULT_DRIVER_VERSION, candidates())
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
                    + "id INTEGER NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score DOUBLE PRECISION NOT NULL,"
                    + "enabled BOOLEAN NOT NULL,"
                    + "created_at DATE NOT NULL"
                    + ")");
            statement.execute("INSERT INTO " + TABLE + " VALUES "
                    + "(1,'Alice',95.50,TRUE,'2024-01-15'),"
                    + "(2,'Bob',88.25,FALSE,'2024-02-20'),"
                    + "(3,'Cara',70.00,TRUE,'2024-03-25')");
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
    @DisplayName("默认驱动 7.0.0-og 全表读取：3 行 5 列类型映射正确")
    public void readsAllRowsWithDefaultDriver() {
        List<Record> records = readViaPlugin(RdbmsConfigBuilder.reader()
                .username(DataxContainers.OPENGAUSS_USERNAME)
                .password(DataxContainers.OPENGAUSS_PASSWORD)
                .jdbcUrl(DataxContainers.openGaussJdbcUrl(container()))
                .table(TABLE)
                .columns(COLUMNS)
                .build());
        assertEquals(3, records.size());

        Set<Long> ids = new HashSet<Long>();
        for (Record record : records) {
            ids.add(record.getColumn(0).asLong());
            if (record.getColumn(0).asLong() == 1L) {
                assertEquals(5, record.getColumnNumber());
                assertEquals("Alice", record.getColumn(1).asString());
                assertEquals(95.5d, record.getColumn(2).asDouble(), 0.001d);
                assertEquals(Boolean.TRUE, record.getColumn(3).asBoolean());
                assertEquals("2024-01-15 00:00:00", record.getColumn(4).asString());
            }
        }
        assertEquals(new HashSet<Long>(Arrays.asList(1L, 2L, 3L)), ids);
    }

    @Test
    @DisplayName("where + splitPk 读取：切分结果并集不重不漏")
    public void readsWithWhereAndSplitPk() {
        Configuration conf = RdbmsConfigBuilder.reader()
                .username(DataxContainers.OPENGAUSS_USERNAME)
                .password(DataxContainers.OPENGAUSS_PASSWORD)
                .jdbcUrl(DataxContainers.openGaussJdbcUrl(container()))
                .table(TABLE)
                .columns("id", "name")
                .where("id >= 2")
                .splitPk("id")
                .build();
        GaussDbReader.Job job = new GaussDbReader.Job();
        job.setPluginJobConf(conf);
        job.init();
        List<Configuration> slices = job.split(2);

        Set<Long> ids = new HashSet<Long>();
        int total = 0;
        try {
            for (Configuration slice : slices) {
                GaussDbReader.Task task = new GaussDbReader.Task();
                task.setPluginJobConf(slice);
                task.setTaskPluginCollector(TestCollectors.noDirty());
                task.init();
                CollectingRecordSender sender = new CollectingRecordSender();
                try {
                    task.startRead(sender);
                } finally {
                    task.post();
                    task.destroy();
                }
                for (Record record : sender.getRecords()) {
                    ids.add(record.getColumn(0).asLong());
                    total++;
                }
            }
        } finally {
            job.post();
            job.destroy();
        }
        assertEquals(2, total, "where id >= 2 应读到 2 行");
        assertEquals(new HashSet<Long>(Arrays.asList(2L, 3L)), ids);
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
                "gaussdb", "reader", DEFAULT_DRIVER_VERSION, candidates(), selectVersion,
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

    private static List<Record> readViaPlugin(Configuration jobConf) {
        GaussDbReader.Job job = new GaussDbReader.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        List<Configuration> slices = job.split(1);

        List<Record> records = new ArrayList<Record>();
        try {
            for (Configuration slice : slices) {
                GaussDbReader.Task task = new GaussDbReader.Task();
                task.setPluginJobConf(slice);
                task.setTaskPluginCollector(TestCollectors.noDirty());
                task.init();
                CollectingRecordSender sender = new CollectingRecordSender();
                try {
                    task.startRead(sender);
                } finally {
                    task.post();
                    task.destroy();
                }
                records.addAll(sender.getRecords());
            }
        } finally {
            job.post();
            job.destroy();
        }
        return records;
    }
}
