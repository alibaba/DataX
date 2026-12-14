package com.alibaba.datax.plugin.writer.mysqlwriter;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.testsupport.RdbmsConfigBuilder;
import com.alibaba.datax.plugin.rdbms.testsupport.RdbmsTestHarness;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.testsupport.containers.DataxContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MySQL Writer 的 Stage-2 集成测试：通过 Testcontainers 拉起真实 MySQL 实例，
 * 直接驱动 CommonRdbmsWriter 的 Job/Task 代码路径，验证单条写入与批量写入落库结果。
 *
 * 本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("MySQL Writer 真实数据库集成测试")
public class MysqlWriterIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";

    private static final String TABLE_ROUND_TRIP = "it_mysql_writer_round_trip";
    private static final String TABLE_BATCH = "it_mysql_writer_batch";

    private static final List<String> COLUMNS = Arrays.asList(
            "id", "name", "score", "enabled", "created_at");

    @Container
    private static final MySQLContainer<?> MYSQL = DataxContainers.mysql(DATABASE);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE_ROUND_TRIP);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_BATCH);

            String createTable = "CREATE TABLE %s ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score DOUBLE NOT NULL,"
                    + "enabled TINYINT(1) NOT NULL,"
                    + "created_at DATE NOT NULL"
                    + ") DEFAULT CHARSET=utf8mb4";
            statement.execute(String.format(createTable, TABLE_ROUND_TRIP));
            statement.execute(String.format(createTable, TABLE_BATCH));
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!MYSQL.isRunning()) {
            return;
        }
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE_ROUND_TRIP);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_BATCH);
        }
    }

    @Test
    @DisplayName("单条写入：五种 Column 类型均按目标表列类型正确落库")
    public void testWriteSingleRecord() throws Exception {
        Record record = TestRecords.typedRow(1L, "Alice", 95.5d, true, "2024-01-15");

        write(TABLE_ROUND_TRIP, 10, null, Arrays.asList(record));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, name, score, enabled, created_at FROM "
                             + TABLE_ROUND_TRIP + " ORDER BY id")) {
            assertTrue(rs.next(), "写入后应当能查询到一条记录");
            assertEquals(1L, rs.getLong("id"));
            assertEquals("Alice", rs.getString("name"));
            assertEquals(95.5d, rs.getDouble("score"), 0.001d);
            assertTrue(rs.getBoolean("enabled"));
            assertEquals("2024-01-15", rs.getDate("created_at").toString());
            assertFalse(rs.next(), "单条写入只应产生一行数据");
        }
    }

    @Test
    @DisplayName("批量写入：batchSize 较小时分多次提交，所有记录均落库")
    public void testWriteBatchRecords() throws Exception {
        List<Record> records = new ArrayList<Record>();
        for (int i = 1; i <= 5; i++) {
            records.add(TestRecords.typedRow(i, "batch-" + i, i * 10.5d,
                    i % 2 == 1, "2024-04-0" + i));
        }

        // 同时覆盖 preSql（@table 占位符）与批量提交（batchSize=2）两条真实代码路径
        write(TABLE_BATCH, 2, "DELETE FROM @table", records);

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT COUNT(*), MIN(id), MAX(id) FROM " + TABLE_BATCH)) {
            assertTrue(rs.next());
            assertEquals(5, rs.getInt(1));
            assertEquals(1L, rs.getLong(2));
            assertEquals(5L, rs.getLong(3));
        }

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, name, score, enabled FROM " + TABLE_BATCH + " ORDER BY id")) {
            int expectedId = 1;
            while (rs.next()) {
                assertEquals(expectedId, rs.getLong("id"));
                assertEquals("batch-" + expectedId, rs.getString("name"));
                assertEquals(expectedId * 10.5d, rs.getDouble("score"), 0.001d);
                assertEquals(expectedId % 2 == 1, rs.getBoolean("enabled"));
                expectedId++;
            }
            assertEquals(6, expectedId, "应当遍历到 5 条记录");
        }
    }

    /**
     * 使用 CommonRdbmsWriter.Job 完成配置预处理、preSql 执行与切分，再由 Task 真正写入数据，无脏数据即通过。
     */
    private static void write(String table, int batchSize, String preSql, List<Record> records) {        RdbmsConfigBuilder builder = RdbmsConfigBuilder.writer()
                .username(USERNAME).password(PASSWORD)
                .jdbcUrl(MYSQL.getJdbcUrl())
                .table(table)
                .columns(COLUMNS)
                .batchSize(batchSize)
                .writeMode("insert");
        if (preSql != null) {
            builder.preSql(preSql);
        }
        Configuration jobConf = builder.build();
        RdbmsTestHarness.write(DataBaseType.MySql, jobConf, records);
    }

    @Test
    @DisplayName("connection 级双账号多表写入：两个受限用户各写各表，preSql 用同一物化账号")
    public void testWriteWithPerConnectionCredentials() throws Exception {
        // 建两个受限用户需要 CREATE USER 权限，用容器 root（MySQLContainer 的 root 密码与测试账号同值）
        try (Connection root = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), "root", PASSWORD);
             Statement statement = root.createStatement()) {
            statement.execute("CREATE USER IF NOT EXISTS 'dx_w1'@'%' IDENTIFIED BY 'dx_w1_pwd'");
            statement.execute("CREATE USER IF NOT EXISTS 'dx_w2'@'%' IDENTIFIED BY 'dx_w2_pwd'");
            statement.execute("GRANT SELECT, INSERT, DELETE ON " + DATABASE + "." + TABLE_ROUND_TRIP + " TO 'dx_w1'@'%'");
            statement.execute("GRANT SELECT, INSERT, DELETE ON " + DATABASE + "." + TABLE_BATCH + " TO 'dx_w2'@'%'");
        }
        try {
            Configuration jobConf = Configuration.from("{\"column\":[\"id\",\"name\",\"score\",\"enabled\",\"created_at\"],"
                    + "\"writeMode\":\"insert\",\"batchSize\":10,"
                    + "\"preSql\":[\"DELETE FROM @table\"],"
                    + "\"connection\":["
                    + "{\"jdbcUrl\":\"" + MYSQL.getJdbcUrl() + "\",\"table\":[\"" + TABLE_ROUND_TRIP + "\"],"
                    + "\"username\":\"dx_w1\",\"password\":\"dx_w1_pwd\"},"
                    + "{\"jdbcUrl\":\"" + MYSQL.getJdbcUrl() + "\",\"table\":[\"" + TABLE_BATCH + "\"],"
                    + "\"username\":\"dx_w2\",\"password\":\"dx_w2_pwd\"}"
                    + "]}");
            List<Record> records = Arrays.asList(
                    TestRecords.typedRow(1L, "conn-w", 1.5d, true, "2024-05-01"),
                    TestRecords.typedRow(2L, "conn-w", 2.5d, false, "2024-05-02"));
            // 多表：每个 slice 写同一组 records（writeAllSlices 驱动 Job/Task 全生命周期）
            RdbmsTestHarness.writeAllSlices(DataBaseType.MySql, jobConf, 2, records);

            for (String table : Arrays.asList(TABLE_ROUND_TRIP, TABLE_BATCH)) {
                try (Connection connection = openConnection();
                     Statement statement = connection.createStatement();
                     ResultSet rs = statement.executeQuery(
                             "SELECT COUNT(*), MIN(name), MAX(name) FROM " + table)) {
                    assertTrue(rs.next());
                    assertEquals(2L, rs.getLong(1), table + " 应写入 2 行");
                    assertEquals("conn-w", rs.getString(2));
                }
            }
        } finally {
            try (Connection root = DriverManager.getConnection(
                    MYSQL.getJdbcUrl(), "root", PASSWORD);
                 Statement statement = root.createStatement()) {
                statement.execute("DROP USER IF EXISTS 'dx_w1'@'%'");
                statement.execute("DROP USER IF EXISTS 'dx_w2'@'%'");
                statement.execute("DELETE FROM " + TABLE_ROUND_TRIP);
                statement.execute("DELETE FROM " + TABLE_BATCH);
            }
        }
    }

    @Test
    @DisplayName("混用（外层 + connection 内账号）：预处理即报错，定位 connection[1]")
    public void testMixedRootAndConnectionCredentialsRejected() {
        Configuration jobConf = RdbmsConfigBuilder.writer()
                .username(USERNAME).password(PASSWORD)
                .jdbcUrl(MYSQL.getJdbcUrl())
                .table(TABLE_ROUND_TRIP)
                .columns(COLUMNS)
                .writeMode("insert")
                .build();
        // 用 Configuration 而非裸 Map：下游对每个元素做 Configuration.from(elem.toString())
        List<Object> conns = jobConf.getList("connection", Object.class);
        Configuration conn2 = Configuration.newDefault();
        conn2.set("jdbcUrl", MYSQL.getJdbcUrl());
        conn2.set("table", Arrays.asList(TABLE_BATCH));
        conn2.set("username", "dx_w2");
        conn2.set("password", "{{SECRET_u38u8w4v}}");
        conns.add(conn2);
        jobConf.set("connection", conns);
        DataXException e = assertThrows(DataXException.class,
                () -> RdbmsTestHarness.writeAllSlices(DataBaseType.MySql, jobConf, 2,
                        Arrays.asList(TestRecords.typedRow(1L, "x", 1d, true, "2024-05-01"))));
        assertTrue(e.getMessage().contains("connection[1]"),
                "报错应定位到混用的 connection[1]: " + e.getMessage());
        assertTrue(e.getMessage().contains("二选一"), e.getMessage());
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(MYSQL.getJdbcUrl(), USERNAME, PASSWORD);
    }
}