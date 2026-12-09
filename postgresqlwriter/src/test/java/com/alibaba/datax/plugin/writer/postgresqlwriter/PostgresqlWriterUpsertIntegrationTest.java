package com.alibaba.datax.plugin.writer.postgresqlwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PostgresqlWriter upsert(writeMode=upsert)的 Stage-2 集成测试：
 * 通过 Testcontainers 拉起真实 PostgreSQL，直接驱动 PostgresqlWriter.Job/Task 插件类，
 * 验证 ON CONFLICT DO UPDATE / DO NOTHING 的落库结果与 insert 旧路径回归。
 *
 * 注意：jdbcUrl 未附加 stringtype=unspecified，数值/时间列完全依赖 ?::type 占位符显式转型。
 * 本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("PostgreSQL Writer upsert 真实数据库集成测试")
public class PostgresqlWriterUpsertIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";

    private static final String TABLE = "it_pg_upsert";
    private static final String TABLE_COMPOSITE = "it_pg_upsert_comp";
    private static final String TABLE_SECOND = "it_pg_upsert_second";
    private static final String TABLE_NO_CONSTRAINT = "it_pg_upsert_noconstraint";
    private static final String TABLE_KEY_ONLY = "it_pg_upsert_keyonly";

    @Container
    private static final PostgreSQLContainer<?> POSTGRESQL = new PostgreSQLContainer<>("postgres:14.15")
            .withDatabaseName(DATABASE)
            .withUsername(USERNAME)
            .withPassword(PASSWORD);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_COMPOSITE);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_SECOND);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_NO_CONSTRAINT);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_KEY_ONLY);
            statement.execute("CREATE TABLE " + TABLE + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score NUMERIC(10,2) NOT NULL,"
                    + "created_at TIMESTAMP NOT NULL)");
            statement.execute("CREATE TABLE " + TABLE_COMPOSITE + " ("
                    + "a INT NOT NULL,"
                    + "b INT NOT NULL,"
                    + "v VARCHAR(64) NOT NULL,"
                    + "UNIQUE (a, b))");
            statement.execute("CREATE TABLE " + TABLE_SECOND + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score NUMERIC(10,2) NOT NULL,"
                    + "created_at TIMESTAMP NOT NULL)");
            // 无任何主键/唯一约束：ON CONFLICT 目标无匹配约束时应当响亮失败
            statement.execute("CREATE TABLE " + TABLE_NO_CONSTRAINT + " ("
                    + "id BIGINT NOT NULL,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score NUMERIC(10,2) NOT NULL,"
                    + "created_at TIMESTAMP NOT NULL)");
            statement.execute("CREATE TABLE " + TABLE_KEY_ONLY + " ("
                    + "k BIGINT NOT NULL PRIMARY KEY)");
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!POSTGRESQL.isRunning()) {
            return;
        }
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_COMPOSITE);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_SECOND);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_NO_CONSTRAINT);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_KEY_ONLY);
        }
    }

    @BeforeEach
    public void cleanTables() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("TRUNCATE TABLE " + TABLE);
            statement.execute("TRUNCATE TABLE " + TABLE_COMPOSITE);
            statement.execute("TRUNCATE TABLE " + TABLE_SECOND);
            statement.execute("TRUNCATE TABLE " + TABLE_NO_CONSTRAINT);
            statement.execute("TRUNCATE TABLE " + TABLE_KEY_ONLY);
        }
    }

    @Test
    @DisplayName("upsert+update：冲突行按 excluded 更新，新行插入（issue #1655 场景）")
    public void upsertUpdatesConflictingRowAndInsertsNew() throws Exception {
        seed("INSERT INTO " + TABLE + " VALUES (1, 'old', 10.00, '2018-01-10 22:00:00')");

        List<Record> records = Arrays.asList(
                record(1L, "postgreOk", 24.50d, "2018-02-22 12:00:00"),
                record(2L, "postgre", 24.00d, "2018-01-10 22:00:00"));
        writeWithPlugin(TABLE, upsertConf(TABLE, "\"uniqueIndexColumn\":[\"id\"]"), records);

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, name, score, created_at FROM " + TABLE + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong("id"));
            assertEquals("postgreOk", rs.getString("name"));
            assertEquals(24.50d, rs.getDouble("score"), 0.001d);
            assertEquals(Timestamp.valueOf("2018-02-22 12:00:00"), rs.getTimestamp("created_at"));
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong("id"));
            assertEquals("postgre", rs.getString("name"));
            assertFalse(rs.next(), "upsert 后应当只有两行");
        }
    }

    @Test
    @DisplayName("upsert+update：显式 updateColumns 只更新指定列，其余列保持原值")
    public void upsertWithUpdateColumnsOnlyUpdatesSpecified() throws Exception {
        seed("INSERT INTO " + TABLE + " VALUES (1, 'old', 10.00, '2018-01-10 22:00:00')");

        writeWithPlugin(TABLE, upsertConf(TABLE,
                        "\"uniqueIndexColumn\":[\"id\"],\"updateColumns\":[\"name\"]"),
                Arrays.asList(record(1L, "new", 99.00d, "2020-01-01 00:00:00")));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT name, score, created_at FROM " + TABLE + " WHERE id = 1")) {
            assertTrue(rs.next());
            assertEquals("new", rs.getString("name"));
            assertEquals(10.00d, rs.getDouble("score"), 0.001d);
            assertEquals(Timestamp.valueOf("2018-01-10 22:00:00"), rs.getTimestamp("created_at"));
        }
    }

    @Test
    @DisplayName("upsert+do nothing：conflictMode=ignore 冲突行保持原值，新行插入")
    public void upsertDoNothingKeepsExistingRow() throws Exception {
        seed("INSERT INTO " + TABLE + " VALUES (1, 'old', 10.00, '2018-01-10 22:00:00')");

        writeWithPlugin(TABLE, upsertConf(TABLE,
                        "\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"ignore\""),
                Arrays.asList(
                        record(1L, "new", 99.00d, "2020-01-01 00:00:00"),
                        record(2L, "fresh", 20.00d, "2020-01-01 00:00:00")));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, name, score FROM " + TABLE + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong("id"));
            assertEquals("old", rs.getString("name"));
            assertEquals(10.00d, rs.getDouble("score"), 0.001d);
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong("id"));
            assertEquals("fresh", rs.getString("name"));
            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("insert 旧路径回归：缺省 writeMode 通过插件类写入行为不变")
    public void insertDefaultThroughPluginUnchanged() throws Exception {
        Configuration conf = baseConf(TABLE);
        writeWithPlugin(TABLE, conf, Arrays.asList(
                record(1L, "a", 1.00d, "2024-01-01 00:00:00"),
                record(2L, "b", 2.00d, "2024-01-02 00:00:00")));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + TABLE)) {
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong(1));
        }
    }

    @Test
    @DisplayName("insert 旧路径回归：显式 writeMode=insert 可用（此前任何 writeMode 都会被拒绝）")
    public void insertExplicitWriteModeAccepted() throws Exception {
        Configuration conf = baseConf(TABLE);
        conf.set("writeMode", "insert");
        writeWithPlugin(TABLE, conf, Arrays.asList(
                record(1L, "a", 1.00d, "2024-01-01 00:00:00")));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT name FROM " + TABLE + " WHERE id = 1")) {
            assertTrue(rs.next());
            assertEquals("a", rs.getString("name"));
            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("insert 旧路径回归：主键冲突仍按脏数据处理，不会更新已有行")
    public void insertConflictStillProducesDirtyRecord() throws Exception {
        seed("INSERT INTO " + TABLE + " VALUES (1, 'old', 10.00, '2018-01-10 22:00:00')");

        Configuration conf = baseConf(TABLE);
        CountingCollector collector = new CountingCollector();
        PostgresqlWriter.Job job = new PostgresqlWriter.Job();
        job.setPluginJobConf(conf);
        job.init();
        job.prepare();
        List<Configuration> slices = job.split(1);
        PostgresqlWriter.Task task = new PostgresqlWriter.Task();
        task.setPluginJobConf(slices.get(0));
        task.setTaskPluginCollector(collector);
        task.init();
        task.prepare();
        task.startWrite(new ListRecordReceiver(Arrays.asList(
                record(1L, "conflict", 99.00d, "2020-01-01 00:00:00"))));
        task.post();
        task.destroy();
        job.post();
        job.destroy();

        assertEquals(1, collector.dirtyCount, "主键冲突应产生一条脏数据");
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT name, score FROM " + TABLE + " WHERE id = 1")) {
            assertTrue(rs.next());
            assertEquals("old", rs.getString("name"));
            assertEquals(10.00d, rs.getDouble("score"), 0.001d);
            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("upsert：复合唯一键作为冲突目标，缺省只更新非冲突列")
    public void upsertWithCompositeUniqueKey() throws Exception {
        seed("INSERT INTO " + TABLE_COMPOSITE + " VALUES (1, 1, 'old')");

        Configuration conf = baseConf(TABLE_COMPOSITE);
        conf.set("column", Arrays.asList("a", "b", "v"));
        conf.set("writeMode", "upsert");
        conf.set("uniqueIndexColumn", Arrays.asList("a", "b"));

        Record r1 = new TestRecord();
        r1.addColumn(new LongColumn(1L));
        r1.addColumn(new LongColumn(1L));
        r1.addColumn(new StringColumn("new"));
        Record r2 = new TestRecord();
        r2.addColumn(new LongColumn(1L));
        r2.addColumn(new LongColumn(2L));
        r2.addColumn(new StringColumn("other"));
        writeWithPlugin(TABLE_COMPOSITE, conf, Arrays.asList(r1, r2));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT a, b, v FROM " + TABLE_COMPOSITE + " ORDER BY a, b")) {
            assertTrue(rs.next());
            assertEquals(1, rs.getInt("a"));
            assertEquals(1, rs.getInt("b"));
            assertEquals("new", rs.getString("v"));
            assertTrue(rs.next());
            assertEquals(1, rs.getInt("a"));
            assertEquals(2, rs.getInt("b"));
            assertEquals("other", rs.getString("v"));
            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("upsert：column 为 * 时预处理展开为真实列并复核冲突列配置")
    public void upsertWithWildcardColumn() throws Exception {
        seed("INSERT INTO " + TABLE + " VALUES (1, 'old', 10.00, '2018-01-10 22:00:00')");

        Configuration conf = upsertConf(TABLE, "\"uniqueIndexColumn\":[\"id\"]");
        conf.set("column", Arrays.asList("*"));
        writeWithPlugin(TABLE, conf, Arrays.asList(
                record(1L, "star", 88.00d, "2021-01-01 00:00:00"),
                record(2L, "fresh", 20.00d, "2021-01-01 00:00:00")));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, name, score FROM " + TABLE + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong("id"));
            assertEquals("star", rs.getString("name"));
            assertEquals(88.00d, rs.getDouble("score"), 0.001d);
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong("id"));
            assertEquals("fresh", rs.getString("name"));
            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("upsert：多表写入按表切分，每个切片携带冲突配置各自生效")
    public void upsertAcrossMultipleTables() throws Exception {
        seed("INSERT INTO " + TABLE + " VALUES (1, 'old', 10.00, '2018-01-10 22:00:00')");
        seed("INSERT INTO " + TABLE_SECOND + " VALUES (1, 'old', 10.00, '2018-01-10 22:00:00')");

        Configuration conf = Configuration.from("{"
                + "\"username\":\"" + USERNAME + "\","
                + "\"password\":\"" + PASSWORD + "\","
                + "\"column\":[\"id\",\"name\",\"score\",\"created_at\"],"
                + "\"batchSize\":2,"
                + "\"writeMode\":\"upsert\","
                + "\"uniqueIndexColumn\":[\"id\"],"
                + "\"connection\":[{"
                + "\"jdbcUrl\":\"" + POSTGRESQL.getJdbcUrl() + "\","
                + "\"table\":[\"" + TABLE + "\",\"" + TABLE_SECOND + "\"]"
                + "}]}");

        PostgresqlWriter.Job job = new PostgresqlWriter.Job();
        job.setPluginJobConf(conf);
        job.init();
        job.prepare();
        List<Configuration> slices = job.split(2);
        assertEquals(2, slices.size(), "两张表应当切分出两个 Task");

        for (Configuration slice : slices) {
            PostgresqlWriter.Task task = new PostgresqlWriter.Task();
            task.setPluginJobConf(slice);
            task.setTaskPluginCollector(new NoDirtyRecordCollector());
            task.init();
            task.prepare();
            task.startWrite(new ListRecordReceiver(Arrays.asList(
                    record(1L, "updated", 66.00d, "2022-02-02 00:00:00"))));
            task.post();
            task.destroy();
        }
        job.post();
        job.destroy();

        for (String table : new String[]{TABLE, TABLE_SECOND}) {
            try (Connection connection = openConnection();
                 Statement statement = connection.createStatement();
                 ResultSet rs = statement.executeQuery(
                         "SELECT name, score FROM " + table + " WHERE id = 1")) {
                assertTrue(rs.next(), table + " 应当存在被更新的冲突行");
                assertEquals("updated", rs.getString("name"));
                assertEquals(66.00d, rs.getDouble("score"), 0.001d);
                assertFalse(rs.next());
            }
        }
    }

    @Test
    @DisplayName("upsert：冲突目标无匹配唯一约束时响亮失败，全部计为脏数据")
    public void upsertWithoutMatchingConstraintFailsLoudly() throws Exception {
        Configuration conf = upsertConf(TABLE_NO_CONSTRAINT, "\"uniqueIndexColumn\":[\"id\"]");
        CountingCollector collector = new CountingCollector();

        PostgresqlWriter.Job job = new PostgresqlWriter.Job();
        job.setPluginJobConf(conf);
        job.init();
        job.prepare();
        List<Configuration> slices = job.split(1);
        PostgresqlWriter.Task task = new PostgresqlWriter.Task();
        task.setPluginJobConf(slices.get(0));
        task.setTaskPluginCollector(collector);
        task.init();
        task.prepare();
        task.startWrite(new ListRecordReceiver(Arrays.asList(
                record(1L, "a", 1.00d, "2024-01-01 00:00:00"),
                record(2L, "b", 2.00d, "2024-01-02 00:00:00"))));
        task.post();
        task.destroy();
        job.post();
        job.destroy();

        assertEquals(2, collector.dirtyCount, "无匹配约束时所有记录都应写入失败");
        assertTrue(collector.lastThrowableMessage != null
                        && collector.lastThrowableMessage.contains("ON CONFLICT"),
                "报错应指向 ON CONFLICT 规格: " + collector.lastThrowableMessage);
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + TABLE_NO_CONSTRAINT)) {
            assertTrue(rs.next());
            assertEquals(0L, rs.getLong(1));
        }
    }

    @Test
    @DisplayName("upsert：写入列全部为冲突列时退化为 DO NOTHING 仍正常写入")
    public void upsertAllColumnsConflictFallsBackToDoNothing() throws Exception {
        seed("INSERT INTO " + TABLE_KEY_ONLY + " VALUES (1)");

        Configuration conf = Configuration.from("{"
                + "\"username\":\"" + USERNAME + "\","
                + "\"password\":\"" + PASSWORD + "\","
                + "\"column\":[\"k\"],"
                + "\"writeMode\":\"upsert\","
                + "\"uniqueIndexColumn\":[\"k\"],"
                + "\"connection\":[{"
                + "\"jdbcUrl\":\"" + POSTGRESQL.getJdbcUrl() + "\","
                + "\"table\":[\"" + TABLE_KEY_ONLY + "\"]"
                + "}]}");

        Record r1 = new TestRecord();
        r1.addColumn(new LongColumn(1L));
        Record r2 = new TestRecord();
        r2.addColumn(new LongColumn(2L));
        writeWithPlugin(TABLE_KEY_ONLY, conf, Arrays.asList(r1, r2));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + TABLE_KEY_ONLY)) {
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong(1), "冲突行保留、新行插入");
        }
    }

    @Test
    @DisplayName("upsert：批量写入失败回退逐行写入，违反约束的行计为脏数据")
    public void upsertDirtyRecordOnNotNullViolation() throws Exception {
        Record bad = new TestRecord();
        bad.addColumn(new LongColumn(2L));
        bad.addColumn(new StringColumn((String) null));
        bad.addColumn(new DoubleColumn(2.00d));
        bad.addColumn(new DateColumn(Timestamp.valueOf("2024-01-02 00:00:00")));

        Configuration conf = upsertConf(TABLE, "\"uniqueIndexColumn\":[\"id\"]");
        CountingCollector collector = new CountingCollector();
        PostgresqlWriter.Job job = new PostgresqlWriter.Job();
        job.setPluginJobConf(conf);
        job.init();
        job.prepare();
        List<Configuration> slices = job.split(1);
        PostgresqlWriter.Task task = new PostgresqlWriter.Task();
        task.setPluginJobConf(slices.get(0));
        task.setTaskPluginCollector(collector);
        task.init();
        task.prepare();
        // batchSize=2：首批 [好,坏] 整体回滚后逐行写入，第二批 [好] 正常提交
        task.startWrite(new ListRecordReceiver(Arrays.asList(
                record(1L, "a", 1.00d, "2024-01-01 00:00:00"),
                bad,
                record(3L, "c", 3.00d, "2024-01-03 00:00:00"))));
        task.post();
        task.destroy();
        job.post();
        job.destroy();

        assertEquals(1, collector.dirtyCount, "仅违反 NOT NULL 的行应成为脏数据");
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT id FROM " + TABLE + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong(1));
            assertTrue(rs.next());
            assertEquals(3L, rs.getLong(1));
            assertFalse(rs.next(), "脏数据行不应落库");
        }
    }

    @Test
    @DisplayName("upsert：writeMode/conflictMode 大小写不敏感")
    public void upsertWriteModeAndConflictModeCaseInsensitive() throws Exception {
        seed("INSERT INTO " + TABLE + " VALUES (1, 'old', 10.00, '2018-01-10 22:00:00')");

        Configuration conf = upsertConf(TABLE,
                "\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"IGNORE\"");
        conf.set("writeMode", "UPSERT");
        writeWithPlugin(TABLE, conf, Arrays.asList(
                record(1L, "new", 99.00d, "2020-01-01 00:00:00"),
                record(2L, "fresh", 20.00d, "2020-01-01 00:00:00")));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, name FROM " + TABLE + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals("old", rs.getString("name"));
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong("id"));
            assertEquals("fresh", rs.getString("name"));
            assertFalse(rs.next());
        }
    }

    /**
     * 驱动真实插件类：PostgresqlWriter.Job 完成校验/预处理/切分，PostgresqlWriter.Task 写入。
     */
    private static void writeWithPlugin(String table, Configuration jobConf, List<Record> records) {
        PostgresqlWriter.Job job = new PostgresqlWriter.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        job.prepare();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单表写入应当只切分出一个 Task");

        PostgresqlWriter.Task task = new PostgresqlWriter.Task();
        task.setPluginJobConf(slices.get(0));
        // 写入失败会被 CommonRdbmsWriter 当作脏数据吞掉，这里用严格收集器让它直接失败
        task.setTaskPluginCollector(new NoDirtyRecordCollector());
        task.init();
        task.prepare();
        task.startWrite(new ListRecordReceiver(records));
        task.post();
        task.destroy();

        job.post();
        job.destroy();
    }

    private static Configuration baseConf(String table) {
        return Configuration.from("{"
                + "\"username\":\"" + USERNAME + "\","
                + "\"password\":\"" + PASSWORD + "\","
                + "\"column\":[\"id\",\"name\",\"score\",\"created_at\"],"
                + "\"batchSize\":2,"
                + "\"connection\":[{"
                + "\"jdbcUrl\":\"" + POSTGRESQL.getJdbcUrl() + "\","
                + "\"table\":[\"" + table + "\"]"
                + "}]}");
    }

    private static Configuration upsertConf(String table, String upsertJson) {
        Configuration conf = baseConf(table);
        conf.set("writeMode", "upsert");
        Configuration extra = Configuration.from("{" + upsertJson + "}");
        for (String key : extra.getKeys()) {
            conf.set(key, extra.get(key));
        }
        return conf;
    }

    private static Record record(long id, String name, double score, String createdAt) {
        Record record = new TestRecord();
        record.addColumn(new LongColumn(id));
        record.addColumn(new StringColumn(name));
        record.addColumn(new DoubleColumn(score));
        record.addColumn(new DateColumn(Timestamp.valueOf(createdAt)));
        return record;
    }

    private static void seed(String sql) throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(POSTGRESQL.getJdbcUrl(), USERNAME, PASSWORD);
    }

    /**
     * 严格收集器：任何一条记录被判为脏数据都立即失败，避免"写入失败但测试通过"。
     */
    private static final class NoDirtyRecordCollector extends TaskPluginCollector {
        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
            throw new AssertionError("写入出现脏数据: " + dirtyRecord + " | " + errorMessage, t);
        }

        @Override
        public void collectMessage(String key, String value) {
            // 集成测试不关心自定义消息
        }
    }

    /**
     * 计数收集器：用于验证冲突/约束违反场景的脏数据行为。
     * 注：CommonRdbmsWriter 通过两参 collectDirtyRecord 上报，errorMessage 为空串，真实报错在 Throwable 中。
     */
    private static final class CountingCollector extends TaskPluginCollector {
        private int dirtyCount;
        private String lastThrowableMessage;

        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
            dirtyCount++;
            lastThrowableMessage = t != null ? t.getMessage() : errorMessage;
        }

        @Override
        public void collectMessage(String key, String value) {
            // 集成测试不关心自定义消息
        }
    }

    /**
     * 按顺序向 Writer 提供内存中的 Record，耗尽后返回 null 以结束写入。
     */
    private static final class ListRecordReceiver implements RecordReceiver {

        private final List<Record> records;
        private int index;

        private ListRecordReceiver(List<Record> records) {
            this.records = records;
        }

        @Override
        public Record getFromReader() {
            if (index >= records.size()) {
                return null;
            }
            return records.get(index++);
        }

        @Override
        public void shutdown() {
            // 测试中无需关闭资源
        }
    }

    /**
     * 最小化的 Record 实现，避免为了集成测试引入 datax-core 依赖。
     */
    private static final class TestRecord implements Record {

        private final List<Column> columns = new ArrayList<Column>();
        private Map<String, String> meta;

        @Override
        public void addColumn(Column column) {
            columns.add(column);
        }

        @Override
        public void setColumn(int i, Column column) {
            while (columns.size() <= i) {
                columns.add(null);
            }
            columns.set(i, column);
        }

        @Override
        public Column getColumn(int i) {
            if (i < 0 || i >= columns.size()) {
                return null;
            }
            return columns.get(i);
        }

        @Override
        public String toString() {
            return columns.toString();
        }

        @Override
        public int getColumnNumber() {
            return columns.size();
        }

        @Override
        public int getByteSize() {
            int byteSize = 0;
            for (Column column : columns) {
                if (column != null) {
                    byteSize += column.getByteSize();
                }
            }
            return byteSize;
        }

        @Override
        public int getMemorySize() {
            return getByteSize();
        }

        @Override
        public void setMeta(Map<String, String> meta) {
            this.meta = meta;
        }

        @Override
        public Map<String, String> getMeta() {
            return meta;
        }
    }
}