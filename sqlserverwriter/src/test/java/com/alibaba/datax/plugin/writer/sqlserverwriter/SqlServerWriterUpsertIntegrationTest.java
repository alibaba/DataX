package com.alibaba.datax.plugin.writer.sqlserverwriter;

import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MSSQLServerContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SqlServerWriter upsert(writeMode=upsert)的 Stage-2 集成测试：
 * 通过 Testcontainers 拉起真实 SQL Server 2019，直接驱动 SqlServerWriter.Job/Task 插件类，
 * 验证 MERGE INTO 的落库结果（replace 冲突更新 / ignore 冲突忽略 / 显式更新列 / 复合匹配列）
 * 与 insert 旧路径回归。
 *
 * <p>本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("SQL Server Writer upsert 真实数据库集成测试")
public class SqlServerWriterUpsertIntegrationTest {

    private static final String TABLE = "it_mssql_upsert";
    private static final String TABLE_COMPOSITE = "it_mssql_upsert_comp";
    private static final String TABLE_KEY_ONLY = "it_mssql_upsert_keyonly";
    private static final String TABLE_MULTI_KEY = "it_mssql_upsert_multikey";
    private static final String TABLE_KEYWORD = "it_mssql_upsert_keyword";

    @Container
    private static final MSSQLServerContainer<?> MSSQL =
            new MSSQLServerContainer<>("mcr.microsoft.com/mssql/server:2019-latest");

    @BeforeEach
    public void resetTables() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("IF OBJECT_ID('" + TABLE + "','U') IS NOT NULL DROP TABLE " + TABLE);
            statement.execute("IF OBJECT_ID('" + TABLE_COMPOSITE + "','U') IS NOT NULL DROP TABLE " + TABLE_COMPOSITE);
            statement.execute("IF OBJECT_ID('" + TABLE_KEY_ONLY + "','U') IS NOT NULL DROP TABLE " + TABLE_KEY_ONLY);
            statement.execute("IF OBJECT_ID('" + TABLE_MULTI_KEY + "','U') IS NOT NULL DROP TABLE " + TABLE_MULTI_KEY);
            statement.execute("IF OBJECT_ID('" + TABLE_KEYWORD + "','U') IS NOT NULL DROP TABLE " + TABLE_KEYWORD);
            statement.execute("CREATE TABLE " + TABLE + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score DECIMAL(10,2) NOT NULL,"
                    + "created_at DATETIME2 NOT NULL)");
            statement.execute("CREATE TABLE " + TABLE_COMPOSITE + " ("
                    + "a INT NOT NULL,"
                    + "b INT NOT NULL,"
                    + "v VARCHAR(64) NOT NULL,"
                    + "CONSTRAINT uk_it_mssql_upsert_comp UNIQUE (a, b))");
            statement.execute("CREATE TABLE " + TABLE_KEY_ONLY + " ("
                    + "k BIGINT NOT NULL PRIMARY KEY)");
            // 两组唯一键：id 主键 + email 唯一，验证多组 ON OR 匹配
            statement.execute("CREATE TABLE " + TABLE_MULTI_KEY + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "email VARCHAR(64) NOT NULL UNIQUE,"
                    + "memo VARCHAR(64) NOT NULL)");
            // 关键字列名与含空格列名，验证 [ ] 自动转义
            statement.execute("CREATE TABLE " + TABLE_KEYWORD + " ("
                    + "[key] BIGINT NOT NULL PRIMARY KEY,"
                    + "[col 1] VARCHAR(64) NOT NULL)");
        }
    }

    @Test
    @DisplayName("upsert+replace：冲突行更新，新行插入")
    public void upsertUpdatesConflictingRowAndInsertsNew() throws Exception {
        seed("INSERT INTO " + TABLE + " VALUES (1, 'old', 10.00, '2018-01-10 22:00:00')");

        List<Record> records = Arrays.asList(
                record(1L, "mssqlOk", 24.50d, "2018-02-22 12:00:00"),
                record(2L, "mssql", 24.00d, "2018-01-10 22:00:00"));
        writeWithPlugin(TABLE, upsertConf(TABLE, "\"uniqueIndexColumn\":[\"id\"]"), records);

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, name, score, created_at FROM " + TABLE + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong("id"));
            assertEquals("mssqlOk", rs.getString("name"));
            assertEquals(24.50d, rs.getDouble("score"), 0.001d);
            assertEquals(Timestamp.valueOf("2018-02-22 12:00:00"), rs.getTimestamp("created_at"));
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong("id"));
            assertEquals("mssql", rs.getString("name"));
            assertFalse(rs.next(), "upsert 后应当只有两行");
        }
    }

    @Test
    @DisplayName("upsert+replace：显式 updateColumn 只更新指定列，其余列保持原值")
    public void upsertWithUpdateColumnsOnlyUpdatesSpecified() throws Exception {
        seed("INSERT INTO " + TABLE + " VALUES (1, 'old', 10.00, '2018-01-10 22:00:00')");

        writeWithPlugin(TABLE, upsertConf(TABLE,
                        "\"uniqueIndexColumn\":[\"id\"],\"updateColumn\":[\"name\"]"),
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
    @DisplayName("upsert+ignore：冲突行保持原值，新行插入")
    public void upsertIgnoreKeepsExistingRow() throws Exception {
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
    @DisplayName("upsert：重跑同一批数据幂等，行数不变")
    public void upsertRerunIsIdempotent() throws Exception {
        List<Record> records = Arrays.asList(
                record(1L, "a", 1.00d, "2024-01-01 00:00:00"),
                record(2L, "b", 2.00d, "2024-01-02 00:00:00"));
        // 同一份配置对象直接复用两次：回归 CommonRdbmsWriter.Job 对已展平配置的防御
        Configuration conf = upsertConf(TABLE, "\"uniqueIndexColumn\":[\"id\"]");
        writeWithPlugin(TABLE, conf, records);
        writeWithPlugin(TABLE, conf, records);

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + TABLE)) {
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong(1));
        }
    }

    @Test
    @DisplayName("upsert：复合匹配列 (a,b) 命中更新，未命中插入")
    public void upsertCompositeConflictColumns() throws Exception {
        seed("INSERT INTO " + TABLE_COMPOSITE + " VALUES (1, 1, 'old')");

        Configuration conf = Configuration.from("{"
                + "\"username\":\"" + MSSQL.getUsername() + "\","
                + "\"password\":\"" + MSSQL.getPassword() + "\","
                + "\"column\":[\"a\",\"b\",\"v\"],"
                + "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"a\",\"b\"],\"conflictMode\":\"replace\","
                + "\"batchSize\":2,"
                + "\"connection\":[{\"jdbcUrl\":\"" + MSSQL.getJdbcUrl() + "\",\"table\":[\"" + TABLE_COMPOSITE + "\"]}]}");

        Record hit = TestRecords.record();
        hit.addColumn(new LongColumn(1L));
        hit.addColumn(new LongColumn(1L));
        hit.addColumn(new StringColumn("new"));
        Record miss = TestRecords.record();
        miss.addColumn(new LongColumn(1L));
        miss.addColumn(new LongColumn(2L));
        miss.addColumn(new StringColumn("fresh"));
        writeWithPlugin(TABLE_COMPOSITE, conf, Arrays.asList(hit, miss));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT a, b, v FROM " + TABLE_COMPOSITE + " ORDER BY a, b")) {
            assertTrue(rs.next());
            assertEquals("new", rs.getString("v"));
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong("b"));
            assertEquals("fresh", rs.getString("v"));
            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("upsert：写入列全部为匹配列时省略 WHEN MATCHED，命中保持原值不报错")
    public void upsertKeyOnlyTableInsertIfAbsent() throws Exception {
        seed("INSERT INTO " + TABLE_KEY_ONLY + " VALUES (1)");

        Configuration conf = Configuration.from("{"
                + "\"username\":\"" + MSSQL.getUsername() + "\","
                + "\"password\":\"" + MSSQL.getPassword() + "\","
                + "\"column\":[\"k\"],"
                + "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"k\"],\"conflictMode\":\"replace\","
                + "\"batchSize\":2,"
                + "\"connection\":[{\"jdbcUrl\":\"" + MSSQL.getJdbcUrl() + "\",\"table\":[\"" + TABLE_KEY_ONLY + "\"]}]}");

        Record exist = TestRecords.record();
        exist.addColumn(new LongColumn(1L));
        Record fresh = TestRecords.record();
        fresh.addColumn(new LongColumn(2L));
        writeWithPlugin(TABLE_KEY_ONLY, conf, Arrays.asList(exist, fresh));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT k FROM " + TABLE_KEY_ONLY + " ORDER BY k")) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong(1));
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong(1));
            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("upsert：多组唯一键 uniqueIndexColumns，任一组命中即更新")
    public void upsertMultipleUniqueGroupsMatchEitherKey() throws Exception {
        seed("INSERT INTO " + TABLE_MULTI_KEY + " VALUES (1, 'a@x', 'old1')");
        seed("INSERT INTO " + TABLE_MULTI_KEY + " VALUES (2, 'b@x', 'old2')");

        Configuration conf = Configuration.from("{"
                + "\"username\":\"" + MSSQL.getUsername() + "\","
                + "\"password\":\"" + MSSQL.getPassword() + "\","
                + "\"column\":[\"id\",\"email\",\"memo\"],"
                + "\"writeMode\":\"upsert\",\"uniqueIndexColumns\":[[\"id\"],[\"email\"]],\"conflictMode\":\"replace\","
                + "\"batchSize\":4,"
                + "\"connection\":[{\"jdbcUrl\":\"" + MSSQL.getJdbcUrl() + "\",\"table\":[\"" + TABLE_MULTI_KEY + "\"]}]}");

        // 命中 id=1（email 不变，只换 memo）；命中 email=b@x（id 不变，只换 memo）；两组都不命中 → 插入。
        // 注：跨组换键（命中 id 组时改 email）会被 CASE 保护为保持原值，避免 T-SQL 5406，另有专项用例。
        Record byId = TestRecords.record();
        byId.addColumn(new LongColumn(1L));
        byId.addColumn(new StringColumn("a@x"));
        byId.addColumn(new StringColumn("byId"));
        Record byEmail = TestRecords.record();
        byEmail.addColumn(new LongColumn(2L));
        byEmail.addColumn(new StringColumn("b@x"));
        byEmail.addColumn(new StringColumn("byEmail"));
        Record fresh = TestRecords.record();
        fresh.addColumn(new LongColumn(4L));
        fresh.addColumn(new StringColumn("d@x"));
        fresh.addColumn(new StringColumn("fresh"));
        writeWithPlugin(TABLE_MULTI_KEY, conf, Arrays.asList(byId, byEmail, fresh));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, email, memo FROM " + TABLE_MULTI_KEY + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong("id"));
            assertEquals("a@x", rs.getString("email"));
            assertEquals("byId", rs.getString("memo"));
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong("id"));
            assertEquals("b@x", rs.getString("email"));
            assertEquals("byEmail", rs.getString("memo"));
            assertTrue(rs.next());
            assertEquals(4L, rs.getLong("id"));
            assertEquals("fresh", rs.getString("memo"));
            assertFalse(rs.next(), "两组唯一键命中都应更新而非插入，共 3 行");
        }
    }

    @Test
    @DisplayName("upsert：多组唯一键下命中组的匹配列不被更新（CASE 保护，避免 T-SQL 5406）")
    public void upsertMultipleGroupsProtectsMatchedKeyColumns() throws Exception {
        seed("INSERT INTO " + TABLE_MULTI_KEY + " VALUES (1, 'a@x', 'old1')");

        Configuration conf = Configuration.from("{"
                + "\"username\":\"" + MSSQL.getUsername() + "\","
                + "\"password\":\"" + MSSQL.getPassword() + "\","
                + "\"column\":[\"id\",\"email\",\"memo\"],"
                + "\"writeMode\":\"upsert\",\"uniqueIndexColumns\":[[\"id\"],[\"email\"]],\"conflictMode\":\"replace\","
                + "\"batchSize\":2,"
                + "\"connection\":[{\"jdbcUrl\":\"" + MSSQL.getJdbcUrl() + "\",\"table\":[\"" + TABLE_MULTI_KEY + "\"]}]}");

        // 命中 id=1 组，但源端 email 给了新值：email 属于另一组匹配列，命中 id 组时不得更新 email
        Record hit = TestRecords.record();
        hit.addColumn(new LongColumn(1L));
        hit.addColumn(new StringColumn("changed@x"));
        hit.addColumn(new StringColumn("newMemo"));
        writeWithPlugin(TABLE_MULTI_KEY, conf, Arrays.asList(hit));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, email, memo FROM " + TABLE_MULTI_KEY)) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong("id"));
            assertEquals("a@x", rs.getString("email"), "命中 id 组时 email 保持原值");
            assertEquals("newMemo", rs.getString("memo"));
            assertFalse(rs.next(), "应当更新而非插入/报错");
        }
    }

    @Test
    @DisplayName("upsert：关键字列 [key] 与含空格列 [col 1] 自动转义，落库正常")
    public void upsertKeywordAndSpacedColumnsEscaped() throws Exception {
        seed("INSERT INTO " + TABLE_KEYWORD + " ([key], [col 1]) VALUES (1, 'old')");

        Configuration conf = Configuration.from("{"
                + "\"username\":\"" + MSSQL.getUsername() + "\","
                + "\"password\":\"" + MSSQL.getPassword() + "\","
                + "\"column\":[\"key\",\"col 1\"],"
                + "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"key\"],\"conflictMode\":\"replace\","
                + "\"batchSize\":2,"
                + "\"connection\":[{\"jdbcUrl\":\"" + MSSQL.getJdbcUrl() + "\",\"table\":[\"" + TABLE_KEYWORD + "\"]}]}");

        Record hit = TestRecords.record();
        hit.addColumn(new LongColumn(1L));
        hit.addColumn(new StringColumn("new"));
        Record fresh = TestRecords.record();
        fresh.addColumn(new LongColumn(2L));
        fresh.addColumn(new StringColumn("fresh"));
        writeWithPlugin(TABLE_KEYWORD, conf, Arrays.asList(hit, fresh));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT [key], [col 1] FROM " + TABLE_KEYWORD + " ORDER BY [key]")) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong(1));
            assertEquals("new", rs.getString(2));
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong(1));
            assertEquals("fresh", rs.getString(2));
            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("insert 旧路径回归：缺省 writeMode 行为不变，主键冲突仍按脏数据处理")
    public void insertConflictStillProducesDirtyRecord() throws Exception {
        seed("INSERT INTO " + TABLE + " VALUES (1, 'old', 10.00, '2018-01-10 22:00:00')");

        TestCollectors.Counting collector = TestCollectors.counting();
        Configuration conf = baseConf(TABLE);
        SqlServerWriter.Job job = new SqlServerWriter.Job();
        job.setPluginJobConf(conf);
        job.init();
        job.prepare();
        List<Configuration> slices = job.split(1);
        SqlServerWriter.Task task = new SqlServerWriter.Task();
        task.setPluginJobConf(slices.get(0));
        task.setTaskPluginCollector(collector);
        task.init();
        task.prepare();
        task.startWrite(TestRecords.receiver(Arrays.asList(
                record(1L, "conflict", 99.00d, "2020-01-01 00:00:00"))));
        task.post();
        task.destroy();
        job.post();
        job.destroy();

        assertEquals(1, collector.getDirtyCount(), "主键冲突应产生一条脏数据");
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT name FROM " + TABLE + " WHERE id = 1")) {
            assertTrue(rs.next());
            assertEquals("old", rs.getString("name"));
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
    @DisplayName("配置校验：upsert 缺少 uniqueIndexColumn / 缺少或非法 conflictMode 在 Job.init 报错")
    public void invalidConfigRejectedAtJobInit() {
        Configuration missing = baseConf(TABLE);
        missing.set("writeMode", "upsert");
        missing.set("conflictMode", "replace");
        SqlServerWriter.Job job1 = new SqlServerWriter.Job();
        job1.setPluginJobConf(missing);
        DataXException e1 = assertThrows(DataXException.class, job1::init);
        assertTrue(e1.getMessage().contains("uniqueIndexColumn"), e1.getMessage());

        Configuration missingConflict = baseConf(TABLE);
        missingConflict.set("writeMode", "upsert");
        Configuration extra = Configuration.from("{\"uniqueIndexColumn\":[\"id\"]}");
        for (String key : extra.getKeys()) {
            missingConflict.set(key, extra.get(key));
        }
        SqlServerWriter.Job job2 = new SqlServerWriter.Job();
        job2.setPluginJobConf(missingConflict);
        DataXException e2 = assertThrows(DataXException.class, job2::init);
        assertTrue(e2.getMessage().contains("conflictMode"), e2.getMessage());

        Configuration badConflict = upsertConf(TABLE, "\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"reject\"");
        SqlServerWriter.Job job3 = new SqlServerWriter.Job();
        job3.setPluginJobConf(badConflict);
        assertThrows(DataXException.class, job3::init);
    }

    /**
     * 驱动真实插件类：SqlServerWriter.Job 完成校验/预处理/切分，SqlServerWriter.Task 写入。
     */
    private static void writeWithPlugin(String table, Configuration jobConf, List<Record> records) {
        SqlServerWriter.Job job = new SqlServerWriter.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        job.prepare();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单表写入应当只切分出一个 Task");

        SqlServerWriter.Task task = new SqlServerWriter.Task();
        task.setPluginJobConf(slices.get(0));
        // 写入失败会被 CommonRdbmsWriter 当作脏数据吞掉，这里用严格收集器让它直接失败
        task.setTaskPluginCollector(TestCollectors.noDirty());
        task.init();
        task.prepare();
        task.startWrite(TestRecords.receiver(records));
        task.post();
        task.destroy();

        job.post();
        job.destroy();
    }

    private static Configuration baseConf(String table) {
        return Configuration.from("{"
                + "\"username\":\"" + MSSQL.getUsername() + "\","
                + "\"password\":\"" + MSSQL.getPassword() + "\","
                + "\"column\":[\"id\",\"name\",\"score\",\"created_at\"],"
                + "\"batchSize\":2,"
                + "\"connection\":[{"
                + "\"jdbcUrl\":\"" + MSSQL.getJdbcUrl() + "\","
                + "\"table\":[\"" + table + "\"]"
                + "}]}");
    }

    private static Configuration upsertConf(String table, String upsertJson) {
        Configuration conf = baseConf(table);
        conf.set("writeMode", "upsert");
        conf.set("conflictMode", "replace");
        Configuration extra = Configuration.from("{" + upsertJson + "}");
        for (String key : extra.getKeys()) {
            conf.set(key, extra.get(key));
        }
        return conf;
    }

    private static Record record(long id, String name, double score, String createdAt) {
        Record record = TestRecords.record();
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
        return DriverManager.getConnection(MSSQL.getJdbcUrl(), MSSQL.getUsername(), MSSQL.getPassword());
    }

}