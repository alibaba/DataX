package com.alibaba.datax.plugin.writer.kingbaseeswriter;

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
 * KingbaseES Writer 服务端版本回归测试基类：对 V8R6 / V9 两个服务端版本
 * 执行同一组用例（真实容器 + 插件自身 Job/Task + DriverLoader 多版本驱动选择）。
 *
 * <p>写入用例同时覆盖批量提交（batchSize=2）与 preSql（@table 占位符），
 * 并由 JDBC 查询核对五种列类型的落库值；另含 serial/bigserial/smallserial 专项用例
 * （KingbaseES 元数据返回伪类型名，需 ?::int / ?::int8 / ?::int2 转型）、
 * 枚举类型用例（混合大小写 / 全小写对照 / schema 限定，#1733 同源问题）
 * 与 char 防截断用例（#1928 同源问题）；驱动矩阵与 reader 保持一致
 * （默认 9.0.1，候选 8.6.1 / 9.0.1，两代驱动与两代服务端交叉兼容，已实测）。</p>
 *
 * <p>KingbaseesWriter.calcValueHolder 对占位符附加 ?::columnType 显式转型，
 * setString 写入数值/布尔列无需 stringtype=unspecified；该策略在 oracle / pg 两种
 * 服务端兼容模式下均实测可写（裸 jdbcUrl）。作为对照：裸 ? 占位符（无显式转型）
 * 在 pg 模式数值列、oracle 模式布尔列上都会被服务端拒绝，不构成可用的写入路径。</p>
 */
abstract class AbstractKingbaseesWriterServerIntegrationTest {

    protected static final String DEFAULT_DRIVER_VERSION = "9.0.1";
    protected static final String TABLE = "it_kingbasees_writer";
    /** serial/bigserial 列专用表：KingbaseES 元数据返回类型名 serial/bigserial（而非 int4/int8）。 */
    protected static final String SEQ_TABLE = "it_kingbasees_writer_seq";
    /** 枚举/char 专项表与类型名（口径同 PostgresqlWriterEnumIntegrationTest，issue #1733 / #1928）。 */
    protected static final String ENUM_SCHEMA = "it_enum_app";
    protected static final String TYPE_MIXED_CASE = "\"UserStatus\"";
    // 全小写对照类型名不要用 userstatus：否则未加引号的 ::UserStatus 被折叠成小写后会命中它，
    // 掩盖掉 #1733 原始的 type "userstatus" does not exist 报错。
    protected static final String TYPE_LOWER_CASE = "lowerstatus";
    protected static final String TABLE_ENUM_MIXED = "it_kb_writer_enum_mixed";
    protected static final String TABLE_ENUM_LOWER = "it_kb_writer_enum_lower";
    protected static final String TABLE_ENUM_SCOPED = ENUM_SCHEMA + ".it_kb_writer_enum_scoped";
    protected static final String TABLE_SMALLSEQ = "it_kb_writer_smallseq";
    protected static final String TABLE_CHAR = "it_kb_writer_char";
    protected static final List<String> COLUMNS = Arrays.asList(
            "id", "name", "score", "enabled", "created_at");
    protected static final List<String> SHIPPED_DRIVER_VERSIONS = Arrays.asList(
            "8.6.1", "9.0.1");

    protected abstract GenericContainer<?> container();

    @BeforeAll
    public static void pinJvmTimeZone() {
        // 与 reader 回归同口径：钉住 JVM 默认时区为 GMT+8，消除 runner 时区差异
        // （造数 java.sql.Date.valueOf 与驱动 setDate/getDate 都依赖 JVM 默认时区）。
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
                "kingbasees", "writer", DEFAULT_DRIVER_VERSION, candidates())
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
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score DOUBLE PRECISION NOT NULL,"
                    + "enabled BOOLEAN NOT NULL,"
                    + "created_at DATE NOT NULL"
                    + ")");
            statement.execute("DROP TABLE IF EXISTS " + SEQ_TABLE);
            statement.execute("CREATE TABLE " + SEQ_TABLE + " ("
                    + "id SERIAL PRIMARY KEY,"
                    + "big BIGSERIAL NOT NULL,"
                    + "name VARCHAR(64) NOT NULL"
                    + ")");
            // 枚举类型（混合大小写 / 全小写对照 / schema 限定）+ smallserial + char 专项表
            statement.execute("DROP SCHEMA IF EXISTS " + ENUM_SCHEMA + " CASCADE");
            statement.execute("DROP TABLE IF EXISTS " + TABLE_ENUM_MIXED);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_ENUM_LOWER);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_SMALLSEQ);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_CHAR);
            statement.execute("DROP TYPE IF EXISTS " + TYPE_MIXED_CASE);
            statement.execute("DROP TYPE IF EXISTS " + TYPE_LOWER_CASE);
            statement.execute("CREATE TYPE " + TYPE_MIXED_CASE + " AS ENUM ('ACTIVE','DISABLED')");
            statement.execute("CREATE TYPE " + TYPE_LOWER_CASE + " AS ENUM ('ACTIVE','DISABLED')");
            statement.execute("CREATE SCHEMA " + ENUM_SCHEMA);
            statement.execute("CREATE TYPE " + ENUM_SCHEMA + "." + TYPE_MIXED_CASE
                    + " AS ENUM ('ACTIVE','DISABLED')");
            statement.execute("CREATE TABLE " + TABLE_ENUM_MIXED + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY, status " + TYPE_MIXED_CASE + " NOT NULL)");
            statement.execute("CREATE TABLE " + TABLE_ENUM_LOWER + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY, status " + TYPE_LOWER_CASE + " NOT NULL)");
            statement.execute("CREATE TABLE " + TABLE_ENUM_SCOPED + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY, status " + ENUM_SCHEMA + "." + TYPE_MIXED_CASE + " NOT NULL)");
            statement.execute("CREATE TABLE " + TABLE_SMALLSEQ + " ("
                    + "id SMALLSERIAL PRIMARY KEY, name VARCHAR(64) NOT NULL)");
            statement.execute("CREATE TABLE " + TABLE_CHAR + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY, c CHAR(4) NOT NULL)");
        }
    }

    protected static void cleanup(GenericContainer<?> container) throws Exception {
        if (!container.isRunning()) {
            return;
        }
        try (Connection connection = openConnection(container);
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("DROP TABLE IF EXISTS " + SEQ_TABLE);
            statement.execute("DROP SCHEMA IF EXISTS " + ENUM_SCHEMA + " CASCADE");
            statement.execute("DROP TABLE IF EXISTS " + TABLE_ENUM_MIXED);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_ENUM_LOWER);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_SMALLSEQ);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_CHAR);
            statement.execute("DROP TYPE IF EXISTS " + TYPE_MIXED_CASE);
            statement.execute("DROP TYPE IF EXISTS " + TYPE_LOWER_CASE);
        }
    }

    protected static Connection openConnection(GenericContainer<?> container) throws Exception {
        Class.forName("com.kingbase8.Driver");
        return DriverManager.getConnection(DataxContainers.kingbaseESJdbcUrl(container),
                DataxContainers.KINGBASEES_USERNAME, DataxContainers.KINGBASEES_PASSWORD);
    }

    @Test
    @DisplayName("默认驱动 9.0.1 批量写入 + preSql：5 行五列类型正确落库")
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
    @DisplayName("serial/bigserial 列写入：元数据返回 serial/bigserial 类型名，?::int / ?::int8 转型正确落库")
    public void writesSerialAndBigserialColumns() throws Exception {
        Configuration conf = RdbmsConfigBuilder.writer()
                .username(DataxContainers.KINGBASEES_USERNAME)
                .password(DataxContainers.KINGBASEES_PASSWORD)
                .jdbcUrl(DataxContainers.kingbaseESJdbcUrl(container()))
                .table(SEQ_TABLE)
                .columns("id", "big", "name")
                .batchSize(2)
                .build();
        writeViaPlugin(conf, Arrays.asList(
                TestRecords.row(10L, 20L, "seq-a"),
                TestRecords.row(11L, 2147483648L, "seq-b")));

        try (Connection connection = openConnection(container());
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, big, name FROM " + SEQ_TABLE + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(10L, rs.getLong("id"));
            assertEquals(20L, rs.getLong("big"));
            assertEquals("seq-a", rs.getString("name"));
            assertTrue(rs.next());
            assertEquals(11L, rs.getLong("id"));
            // 超出 int4 范围的值验证 bigserial 确实按 int8 写入
            assertEquals(2147483648L, rs.getLong("big"));
            assertEquals("seq-b", rs.getString("name"));
            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("混合大小写枚举类型：写入 \"UserStatus\" 列应落库（#1733 同源问题，pg 模式未加引号会报 type does not exist）")
    public void writesMixedCaseEnumType() throws Exception {
        writeEnumRow(TABLE_ENUM_MIXED);
        assertEnumRow(TABLE_ENUM_MIXED);
    }

    @Test
    @DisplayName("全小写枚举类型对照：未加引号路径本就可用，加引号后仍正常")
    public void writesLowerCaseEnumType() throws Exception {
        writeEnumRow(TABLE_ENUM_LOWER);
        assertEnumRow(TABLE_ENUM_LOWER);
    }

    @Test
    @DisplayName("schema 限定枚举：驱动返回已带引号形式，不得重复加引号")
    public void writesSchemaQualifiedEnumType() throws Exception {
        writeEnumRow(TABLE_ENUM_SCOPED);
        assertEnumRow(TABLE_ENUM_SCOPED);
    }

    @Test
    @DisplayName("smallserial 列写入：元数据返回伪类型名 smallserial，?::int2 转型正确落库")
    public void writesSmallserialColumn() throws Exception {
        Configuration conf = RdbmsConfigBuilder.writer()
                .username(DataxContainers.KINGBASEES_USERNAME)
                .password(DataxContainers.KINGBASEES_PASSWORD)
                .jdbcUrl(DataxContainers.kingbaseESJdbcUrl(container()))
                .table(TABLE_SMALLSEQ)
                .columns("id", "name")
                .build();
        writeViaPlugin(conf, Arrays.asList(TestRecords.row(5L, "small")));
        try (Connection connection = openConnection(container());
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT id, name FROM " + TABLE_SMALLSEQ)) {
            assertTrue(rs.next());
            assertEquals(5L, rs.getLong("id"));
            assertEquals("small", rs.getString("name"));
            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("char 列写入不截断：?::char 等价 character(1) 会把 '0123' 截成 '0'（#1928 同源），应转 varchar")
    public void writesCharColumnWithoutTruncation() throws Exception {
        Configuration conf = RdbmsConfigBuilder.writer()
                .username(DataxContainers.KINGBASEES_USERNAME)
                .password(DataxContainers.KINGBASEES_PASSWORD)
                .jdbcUrl(DataxContainers.kingbaseESJdbcUrl(container()))
                .table(TABLE_CHAR)
                .columns("id", "c")
                .build();
        writeViaPlugin(conf, Arrays.asList(TestRecords.row(1L, "0123")));
        try (Connection connection = openConnection(container());
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT c FROM " + TABLE_CHAR + " WHERE id = 1")) {
            assertTrue(rs.next());
            assertEquals("0123", rs.getString(1), "CHAR(4) 列应完整保留 '0123'，不能被截成 '0'");
        }
    }

    private void writeEnumRow(String table) {
        Configuration conf = RdbmsConfigBuilder.writer()
                .username(DataxContainers.KINGBASEES_USERNAME)
                .password(DataxContainers.KINGBASEES_PASSWORD)
                .jdbcUrl(DataxContainers.kingbaseESJdbcUrl(container()))
                .table(table)
                .columns("id", "status")
                .build();
        writeViaPlugin(conf, Arrays.asList(TestRecords.row(1L, "ACTIVE")));
    }

    private void assertEnumRow(String table) throws Exception {
        try (Connection connection = openConnection(container());
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT id, status FROM " + table)) {
            assertTrue(rs.next(), "写入后应当能查询到一条记录");
            assertEquals(1L, rs.getLong("id"));
            assertEquals("ACTIVE", rs.getString("status"));
            assertFalse(rs.next(), "只应写入一条记录");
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
                "kingbasees", "writer", DEFAULT_DRIVER_VERSION, candidates(), selectVersion,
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

    private Configuration writerConf() {
        return RdbmsConfigBuilder.writer()
                .username(DataxContainers.KINGBASEES_USERNAME)
                .password(DataxContainers.KINGBASEES_PASSWORD)
                .jdbcUrl(DataxContainers.kingbaseESJdbcUrl(container()))
                .table(TABLE)
                .columns(COLUMNS)
                .batchSize(2)
                .preSql("DELETE FROM @table")
                .build();
    }

    private static void writeViaPlugin(Configuration jobConf, List<Record> records) {
        KingbaseesWriter.Job job = new KingbaseesWriter.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        job.prepare();
        List<Configuration> slices = job.split(1);
        assertFalse(slices.isEmpty(), "writer split 结果不应为空");
        for (Configuration slice : slices) {
            KingbaseesWriter.Task task = new KingbaseesWriter.Task();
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
