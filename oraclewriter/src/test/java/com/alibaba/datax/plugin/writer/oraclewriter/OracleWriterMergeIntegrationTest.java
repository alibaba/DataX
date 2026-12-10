package com.alibaba.datax.plugin.writer.oraclewriter;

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
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.oracle.OracleContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * OracleWriter merge(writeMode=merge)的 Stage-2 集成测试：
 * 通过 Testcontainers 拉起真实 Oracle Database 23ai Free，直接驱动 OracleWriter.Job/Task 插件类，
 * 验证 MERGE INTO 的落库结果（冲突更新/新行插入/显式更新列/复合匹配列/仅匹配列）与 insert 旧路径回归。
 *
 * <p>本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("Oracle Writer merge 真实数据库集成测试")
public class OracleWriterMergeIntegrationTest {

    private static final String TABLE = "it_ora_merge";
    private static final String TABLE_COMPOSITE = "it_ora_merge_comp";
    private static final String TABLE_KEY_ONLY = "it_ora_merge_keyonly";
    private static final String TABLE_NO_CONSTRAINT = "it_ora_merge_nocons";

    @Container
    private static final OracleContainer ORACLE =
            new OracleContainer("gvenzl/oracle-free:23-slim")
                    .withStartupTimeout(Duration.ofMinutes(3));

    @BeforeEach
    public void resetTables() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            dropQuietly(statement, TABLE);
            dropQuietly(statement, TABLE_COMPOSITE);
            dropQuietly(statement, TABLE_KEY_ONLY);
            dropQuietly(statement, TABLE_NO_CONSTRAINT);
            statement.execute("CREATE TABLE " + TABLE + " ("
                    + "id NUMBER(19) NOT NULL PRIMARY KEY,"
                    + "name VARCHAR2(64) NOT NULL,"
                    + "score NUMBER(10,2) NOT NULL,"
                    + "created_at DATE NOT NULL)");
            statement.execute("CREATE TABLE " + TABLE_COMPOSITE + " ("
                    + "a NUMBER(10) NOT NULL,"
                    + "b NUMBER(10) NOT NULL,"
                    + "v VARCHAR2(64) NOT NULL,"
                    + "CONSTRAINT uk_it_ora_merge_comp UNIQUE (a, b))");
            statement.execute("CREATE TABLE " + TABLE_KEY_ONLY + " ("
                    + "k NUMBER(19) NOT NULL PRIMARY KEY)");
            // 无任何主键/唯一约束：MERGE 只会不断插入，不会更新
            statement.execute("CREATE TABLE " + TABLE_NO_CONSTRAINT + " ("
                    + "id NUMBER(19) NOT NULL,"
                    + "name VARCHAR2(64) NOT NULL)");
        }
    }

    @Test
    @DisplayName("merge：冲突行更新，新行插入")
    public void mergeUpdatesConflictingRowAndInsertsNew() throws Exception {
        seed("INSERT INTO " + TABLE + " VALUES (1, 'old', 10.00, TO_DATE('2018-01-10 22:00:00','YYYY-MM-DD HH24:MI:SS'))");

        List<Record> records = Arrays.asList(
                record(1L, "oraOk", 24.50d, "2018-02-22 12:00:00"),
                record(2L, "ora", 24.00d, "2018-01-10 22:00:00"));
        writeWithPlugin(TABLE, mergeConf(TABLE, "\"uniqueIndexColumn\":[\"id\"]"), records);

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, name, score, created_at FROM " + TABLE + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong("id"));
            assertEquals("oraOk", rs.getString("name"));
            assertEquals(24.50d, rs.getDouble("score"), 0.001d);
            assertEquals(Timestamp.valueOf("2018-02-22 12:00:00"), rs.getTimestamp("created_at"));
            assertTrue(rs.next());
            assertEquals(2L, rs.getLong("id"));
            assertEquals("ora", rs.getString("name"));
            assertFalse(rs.next(), "merge 后应当只有两行");
        }
    }

    @Test
    @DisplayName("merge：显式 updateColumn 只更新指定列，其余列保持原值")
    public void mergeWithUpdateColumnsOnlyUpdatesSpecified() throws Exception {
        seed("INSERT INTO " + TABLE + " VALUES (1, 'old', 10.00, TO_DATE('2018-01-10 22:00:00','YYYY-MM-DD HH24:MI:SS'))");

        writeWithPlugin(TABLE, mergeConf(TABLE,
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
    @DisplayName("merge：重跑同一批数据幂等，行数不变")
    public void mergeRerunIsIdempotent() throws Exception {
        List<Record> records = Arrays.asList(
                record(1L, "a", 1.00d, "2024-01-01 00:00:00"),
                record(2L, "b", 2.00d, "2024-01-02 00:00:00"));
        // 同一份配置对象直接复用两次：回归 CommonRdbmsWriter.Job 对已展平配置的防御
        Configuration conf = mergeConf(TABLE, "\"uniqueIndexColumn\":[\"id\"]");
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
    @DisplayName("merge：复合匹配列 (a,b) 命中更新，未命中插入")
    public void mergeCompositeConflictColumns() throws Exception {
        seed("INSERT INTO " + TABLE_COMPOSITE + " VALUES (1, 1, 'old')");

        Configuration conf = Configuration.from("{"
                + "\"username\":\"" + ORACLE.getUsername() + "\","
                + "\"password\":\"" + ORACLE.getPassword() + "\","
                + "\"column\":[\"a\",\"b\",\"v\"],"
                + "\"writeMode\":\"merge\",\"uniqueIndexColumn\":[\"a\",\"b\"],"
                + "\"batchSize\":2,"
                + "\"connection\":[{\"jdbcUrl\":\"" + ORACLE.getJdbcUrl() + "\",\"table\":[\"" + TABLE_COMPOSITE + "\"]}]}");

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
    @DisplayName("merge：写入列全部为匹配列时省略 WHEN MATCHED，命中保持原值不报错")
    public void mergeKeyOnlyTableInsertIfAbsent() throws Exception {
        seed("INSERT INTO " + TABLE_KEY_ONLY + " VALUES (1)");

        Configuration conf = Configuration.from("{"
                + "\"username\":\"" + ORACLE.getUsername() + "\","
                + "\"password\":\"" + ORACLE.getPassword() + "\","
                + "\"column\":[\"k\"],"
                + "\"writeMode\":\"merge\",\"uniqueIndexColumn\":[\"k\"],"
                + "\"batchSize\":2,"
                + "\"connection\":[{\"jdbcUrl\":\"" + ORACLE.getJdbcUrl() + "\",\"table\":[\"" + TABLE_KEY_ONLY + "\"]}]}");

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
    @DisplayName("insert 旧路径回归：缺省 writeMode 行为不变，主键冲突仍按脏数据处理")
    public void insertConflictStillProducesDirtyRecord() throws Exception {
        seed("INSERT INTO " + TABLE + " VALUES (1, 'old', 10.00, TO_DATE('2018-01-10 22:00:00','YYYY-MM-DD HH24:MI:SS'))");

        TestCollectors.Counting collector = TestCollectors.counting();
        Configuration conf = baseConf(TABLE);
        OracleWriter.Job job = new OracleWriter.Job();
        job.setPluginJobConf(conf);
        job.init();
        job.prepare();
        List<Configuration> slices = job.split(1);
        OracleWriter.Task task = new OracleWriter.Task();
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
    @DisplayName("配置校验：merge 缺少 uniqueIndexColumn / 非法 writeMode 在 Job.init 报错")
    public void invalidConfigRejectedAtJobInit() {
        Configuration missing = baseConf(TABLE);
        missing.set("writeMode", "merge");
        OracleWriter.Job job1 = new OracleWriter.Job();
        job1.setPluginJobConf(missing);
        DataXException e1 = assertThrows(DataXException.class, job1::init);
        assertTrue(e1.getMessage().contains("uniqueIndexColumn"), e1.getMessage());

        Configuration badMode = baseConf(TABLE);
        badMode.set("writeMode", "replace");
        OracleWriter.Job job2 = new OracleWriter.Job();
        job2.setPluginJobConf(badMode);
        assertThrows(DataXException.class, job2::init);
    }

    /**
     * 驱动真实插件类：OracleWriter.Job 完成校验/预处理/切分，OracleWriter.Task 写入。
     */
    private static void writeWithPlugin(String table, Configuration jobConf, List<Record> records) {
        OracleWriter.Job job = new OracleWriter.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        job.prepare();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单表写入应当只切分出一个 Task");

        OracleWriter.Task task = new OracleWriter.Task();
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
                + "\"username\":\"" + ORACLE.getUsername() + "\","
                + "\"password\":\"" + ORACLE.getPassword() + "\","
                + "\"column\":[\"id\",\"name\",\"score\",\"created_at\"],"
                + "\"batchSize\":2,"
                + "\"connection\":[{"
                + "\"jdbcUrl\":\"" + ORACLE.getJdbcUrl() + "\","
                + "\"table\":[\"" + table + "\"]"
                + "}]}");
    }

    private static Configuration mergeConf(String table, String mergeJson) {
        Configuration conf = baseConf(table);
        conf.set("writeMode", "merge");
        Configuration extra = Configuration.from("{" + mergeJson + "}");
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

    private static void dropQuietly(Statement statement, String table) {
        try {
            statement.execute("DROP TABLE " + table);
        } catch (Exception ignore) {
            // 表不存在时忽略
        }
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(ORACLE.getJdbcUrl(), ORACLE.getUsername(), ORACLE.getPassword());
    }
}