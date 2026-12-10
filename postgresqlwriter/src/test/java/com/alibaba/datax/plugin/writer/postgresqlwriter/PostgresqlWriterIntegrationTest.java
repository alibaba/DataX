package com.alibaba.datax.plugin.writer.postgresqlwriter;

import com.alibaba.datax.common.element.Record;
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
import org.testcontainers.containers.PostgreSQLContainer;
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
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PostgreSQL Writer 的 Stage-2 集成测试：通过 Testcontainers 拉起真实 PostgreSQL 实例，
 * 直接驱动 CommonRdbmsWriter 的 Job/Task 代码路径，验证单条写入与批量写入落库结果。
 *
 * 本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("PostgreSQL Writer 真实数据库集成测试")
public class PostgresqlWriterIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";

    private static final String TABLE_ROUND_TRIP = "it_pg_writer_round_trip";
    private static final String TABLE_BATCH = "it_pg_writer_batch";

    private static final List<String> COLUMNS = Arrays.asList(
            "id", "name", "score", "enabled", "created_at");

    @Container
    private static final PostgreSQLContainer<?> POSTGRESQL = DataxContainers.postgresWriter(DATABASE);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE_ROUND_TRIP);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_BATCH);

            String createTable = "CREATE TABLE %s ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score DOUBLE PRECISION NOT NULL,"
                    + "enabled BOOLEAN NOT NULL,"
                    + "created_at DATE NOT NULL"
                    + ")";
            statement.execute(String.format(createTable, TABLE_ROUND_TRIP));
            statement.execute(String.format(createTable, TABLE_BATCH));
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!POSTGRESQL.isRunning()) {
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
            assertEquals(5L, rs.getLong(1));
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
     * 使用 CommonRdbmsWriter.Job 完成配置预处理、preSql 执行与切分，再由 Task 真正写入数据。
     * 写入失败会被当作脏数据吞掉，RdbmsTestHarness 用严格收集器让它直接失败。
     */
    private static void write(String table, int batchSize, String preSql, List<Record> records) {
        RdbmsConfigBuilder builder = RdbmsConfigBuilder.writer()
                .username(USERNAME).password(PASSWORD)
                .jdbcUrl(POSTGRESQL.getJdbcUrl())
                .table(table)
                .columns(COLUMNS)
                .batchSize(batchSize)
                .writeMode("insert");
        if (preSql != null) {
            builder.preSql(preSql);
        }
        Configuration jobConf = builder.build();
        RdbmsTestHarness.write(DataBaseType.PostgreSQL, jobConf, records);
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(POSTGRESQL.getJdbcUrl(), USERNAME, PASSWORD);
    }
}