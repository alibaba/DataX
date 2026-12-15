package com.alibaba.datax.plugin.reader.kingbaseesreader;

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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * KingbaseES Reader 服务端版本回归测试基类：对 V8R6 / V9 两个服务端版本
 * 执行同一组用例（真实容器 + 插件自身 Job/Task + DriverLoader 多版本驱动选择）。
 *
 * <p>默认驱动为 9.0.1（与 plugin.json 一致，V9 系列最新）；每个服务端版本同时验证
 * 与其对应的驱动候选（V8R6 -&gt; 8.6.1，V9 -&gt; 9.0.1）可加载、可建连，以及发布包
 * 携带的全部 2 个驱动版本（8.6.1 / 9.0.1）在隔离类加载器中都能被 DriverLoader
 * 选中并连接成功（两代驱动与两代服务端交叉兼容，已实测）。</p>
 *
 * <p>容器为 if010 社区镜像，服务端兼容模式（oracle / pg，建库时固定）由子类指定：
 * oracle 模式 DATE 列按 timestamp 返回，asString 渲染为 "2024-01-15 00:00:00"；
 * pg 模式 DATE 为纯日期（Types.DATE），asString 渲染为 "2024-01-15"——断言按模式区分。
 * 每个服务端版本×兼容模式组合都验证服务端实际初始化模式（'' IS NULL / dual 行为差异）。</p>
 */
abstract class AbstractKingbaseesReaderServerIntegrationTest {

    protected static final String DEFAULT_DRIVER_VERSION = "9.0.1";
    protected static final String TABLE = "it_kingbasees_reader";
    protected static final List<String> COLUMNS = Arrays.asList(
            "id", "name", "score", "enabled", "created_at");
    protected static final List<String> SHIPPED_DRIVER_VERSIONS = Arrays.asList(
            "8.6.1", "9.0.1");

    protected abstract GenericContainer<?> container();

    @BeforeAll
    public static void pinJvmTimeZone() {
        // 与 gaussdb 回归同口径：DateColumn.asString 固定按 GMT+8 渲染，
        // CI runner 时区是 UTC，不钉住会把 2024-01-15 渲染成 2024-01-15 08:00:00；
        // 统一钉 GMT+8，保证任何 runner 上断言值一致（父类 @BeforeAll 先于子类执行）。
        TimeZone.setDefault(TimeZone.getTimeZone("GMT+8"));
    }

    /** select version() 里用于识别服务端版本的子串（镜像 tag 钉死，版本串确定）。 */
    protected abstract String expectedServerVersion();

    /** 与该服务端大版本配套的驱动版本（V8R6 -> 8.6.1，V9 -> 9.0.1）。 */
    protected abstract String matchingDriverVersion();

    /** 容器初始化的兼容模式（DataxContainers.KINGBASEES_DB_MODE_*）。 */
    protected abstract String compatMode();

    protected static Map<String, File> candidates() throws Exception {
        return DriverLoaderTestSupport.versions(
                "8.6.1", DriverLoaderTestSupport.findJar("kingbase8-8.6.1"),
                "9.0.1", DriverLoaderTestSupport.findJar("kingbase8-9.0.1"));
    }

    protected static void setUpDataxHome() throws Exception {
        System.setProperty("datax.home", DriverLoaderTestSupport.buildPluginLayout(
                "kingbasees", "reader", DEFAULT_DRIVER_VERSION, candidates())
                .toAbsolutePath().toString());
    }

    protected static void clearDataxHome() {
        System.clearProperty("datax.home");
    }

    protected static void seed(final GenericContainer<?> container) throws Exception {
        // 等 server 可鉴权（端口就绪后初始化收尾可能还需数秒）
        Await.until("KingbaseES server 可连接", 180_000L, 1000L,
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
        Class.forName("com.kingbase8.Driver");
        return DriverManager.getConnection(DataxContainers.kingbaseESJdbcUrl(container),
                DataxContainers.KINGBASEES_USERNAME, DataxContainers.KINGBASEES_PASSWORD);
    }

    @Test
    @DisplayName("默认驱动 9.0.1 全表读取：3 行 5 列类型映射正确")
    public void readsAllRowsWithDefaultDriver() {
        List<Record> records = readViaPlugin(RdbmsConfigBuilder.reader()
                .username(DataxContainers.KINGBASEES_USERNAME)
                .password(DataxContainers.KINGBASEES_PASSWORD)
                .jdbcUrl(DataxContainers.kingbaseESJdbcUrl(container()))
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
                // oracle 模式 DATE 按 timestamp 返回（带时分秒）；pg 模式 DATE 为纯日期
                String expectedDate = DataxContainers.KINGBASEES_DB_MODE_ORACLE.equals(compatMode())
                        ? "2024-01-15 00:00:00" : "2024-01-15";
                assertEquals(expectedDate, record.getColumn(4).asString());
            }
        }
        assertEquals(new HashSet<Long>(Arrays.asList(1L, 2L, 3L)), ids);
    }

    @Test
    @DisplayName("where + splitPk 读取：切分结果并集不重不漏")
    public void readsWithWhereAndSplitPk() {
        Configuration conf = RdbmsConfigBuilder.reader()
                .username(DataxContainers.KINGBASEES_USERNAME)
                .password(DataxContainers.KINGBASEES_PASSWORD)
                .jdbcUrl(DataxContainers.kingbaseESJdbcUrl(container()))
                .table(TABLE)
                .columns("id", "name")
                .where("id >= 2")
                .splitPk("id")
                .build();
        KingbaseesReader.Job job = new KingbaseesReader.Job();
        job.setPluginJobConf(conf);
        job.init();
        List<Configuration> slices = job.split(2);

        Set<Long> ids = new HashSet<Long>();
        int total = 0;
        try {
            for (Configuration slice : slices) {
                KingbaseesReader.Task task = new KingbaseesReader.Task();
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
    @DisplayName("服务端兼容模式与容器初始化参数一致（'' IS NULL / dual 行为差异）")
    public void serverCompatibilityModeMatches() throws Exception {
        try (Connection connection = openConnection(container());
             Statement statement = connection.createStatement()) {
            if (DataxContainers.KINGBASEES_DB_MODE_ORACLE.equals(compatMode())) {
                // oracle 模式：空串即 NULL，且存在 dual 虚表
                try (ResultSet rs = statement.executeQuery("SELECT '' IS NULL FROM dual")) {
                    assertTrue(rs.next());
                    assertTrue(rs.getBoolean(1), "oracle 兼容模式应 '' IS NULL = true");
                }
            } else {
                // pg 模式：空串不是 NULL，dual 不存在
                try (ResultSet rs = statement.executeQuery("SELECT '' IS NULL")) {
                    assertTrue(rs.next());
                    assertFalse(rs.getBoolean(1), "pg 兼容模式应 '' IS NULL = false");
                }
            }
        }
    }

    @Test
    @DisplayName("未配置 driverVersion：回退默认 9.0.1")
    public void defaultDriverVersionFallsBackTo901() throws Exception {
        assertConnectsWithDriver(null, "9.0.1");
    }

    @Test
    @DisplayName("driverVersion 指定与服务端匹配的驱动版本：实际加载对应 candidate jar")
    public void matchingDriverVersionConnects() throws Exception {
        assertConnectsWithDriver(matchingDriverVersion(), matchingDriverVersion());
    }

    @Test
    @DisplayName("发布包携带的 8.6.1 / 9.0.1 驱动候选均可被 DriverLoader 加载并连接")
    public void allShippedDriverVersionsConnect() throws Exception {
        for (String version : SHIPPED_DRIVER_VERSIONS) {
            assertConnectsWithDriver(version, version);
        }
    }

    private void assertConnectsWithDriver(String selectVersion, String expectedDriverVersion)
            throws Exception {
        try (Connection connection = DriverLoaderTestSupport.connectWithDriver(
                "kingbasees", "reader", DEFAULT_DRIVER_VERSION, candidates(), selectVersion,
                "KingbaseES", DataxContainers.kingbaseESJdbcUrl(container()),
                DataxContainers.KINGBASEES_USERNAME, DataxContainers.KINGBASEES_PASSWORD)) {
            String from = connection.getClass().getProtectionDomain()
                    .getCodeSource().getLocation().toString();
            assertTrue(from.contains("kingbase8-" + expectedDriverVersion),
                    "期望加载 kingbase8-" + expectedDriverVersion + "，实际: " + from);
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
        KingbaseesReader.Job job = new KingbaseesReader.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        List<Configuration> slices = job.split(1);

        List<Record> records = new ArrayList<Record>();
        try {
            for (Configuration slice : slices) {
                KingbaseesReader.Task task = new KingbaseesReader.Task();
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
