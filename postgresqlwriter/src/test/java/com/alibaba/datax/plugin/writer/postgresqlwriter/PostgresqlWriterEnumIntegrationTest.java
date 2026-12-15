package com.alibaba.datax.plugin.writer.postgresqlwriter;

import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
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
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PostgreSQL Writer 枚举类型集成测试（issue #1733）：
 * 目标列使用带引号的混合大小写枚举类型名 {@code "UserStatus"} 时，
 * 写入路径必须依据 JDBC 列元数据生成带引号的 {@code ?::"UserStatus"}，
 * 不能把原始 typname {@code UserStatus} 未加引号拼进 SQL（会被折叠为小写）。
 *
 * 本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("PostgreSQL Writer 枚举类型真实数据库集成测试")
public class PostgresqlWriterEnumIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";

    private static final String SCHEMA_QUALIFIED = "it_enum_app";
    private static final String TYPE_MIXED_CASE = "\"UserStatus\"";
    // 全小写对照类型名不要用 userstatus：否则未加引号的 ::UserStatus 会被折叠成小写后命中它，
    // 掩盖掉 issue #1733 原始的 type "userstatus" does not exist 报错。
    private static final String TYPE_LOWER_CASE = "lowerstatus";
    private static final String TABLE_MIXED_CASE = "it_pg_writer_enum_mixed";
    private static final String TABLE_LOWER_CASE = "it_pg_writer_enum_lower";
    private static final String TABLE_SCHEMA_QUALIFIED = SCHEMA_QUALIFIED + ".it_pg_writer_enum_scoped";
    private static final List<String> COLUMNS = Arrays.asList("id", "status");

    @Container
    private static final PostgreSQLContainer<?> POSTGRESQL = DataxContainers.postgres(DATABASE);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP SCHEMA IF EXISTS " + SCHEMA_QUALIFIED + " CASCADE");
            statement.execute("DROP TABLE IF EXISTS " + TABLE_MIXED_CASE);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_LOWER_CASE);
            statement.execute("DROP TYPE IF EXISTS " + TYPE_MIXED_CASE);
            statement.execute("DROP TYPE IF EXISTS " + TYPE_LOWER_CASE);

            statement.execute("CREATE TYPE " + TYPE_MIXED_CASE + " AS ENUM ('ACTIVE', 'DISABLED')");
            statement.execute("CREATE TYPE " + TYPE_LOWER_CASE + " AS ENUM ('ACTIVE', 'DISABLED')");
            statement.execute("CREATE TABLE " + TABLE_MIXED_CASE + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "status " + TYPE_MIXED_CASE + " NOT NULL"
                    + ")");
            statement.execute("CREATE TABLE " + TABLE_LOWER_CASE + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "status " + TYPE_LOWER_CASE + " NOT NULL"
                    + ")");

            // schema 限定枚举类型：pgjdbc 返回的列类型名已自带引号，验证不会被重复加引号
            statement.execute("CREATE SCHEMA " + SCHEMA_QUALIFIED);
            statement.execute("CREATE TYPE " + SCHEMA_QUALIFIED + "." + TYPE_MIXED_CASE
                    + " AS ENUM ('ACTIVE', 'DISABLED')");
            statement.execute("CREATE TABLE " + TABLE_SCHEMA_QUALIFIED + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "status " + SCHEMA_QUALIFIED + "." + TYPE_MIXED_CASE + " NOT NULL"
                    + ")");
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!POSTGRESQL.isRunning()) {
            return;
        }
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP SCHEMA IF EXISTS " + SCHEMA_QUALIFIED + " CASCADE");
            statement.execute("DROP TABLE IF EXISTS " + TABLE_MIXED_CASE);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_LOWER_CASE);
            statement.execute("DROP TYPE IF EXISTS " + TYPE_MIXED_CASE);
            statement.execute("DROP TYPE IF EXISTS " + TYPE_LOWER_CASE);
        }
    }

    @Test
    @DisplayName("混合大小写枚举类型：写入 \"UserStatus\" 列应落库（issue #1733）")
    public void testWriteMixedCaseEnumType() throws Exception {
        writeWithPlugin(TABLE_MIXED_CASE, "ACTIVE");

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, status::text FROM " + TABLE_MIXED_CASE)) {
            assertTrue(rs.next(), "写入后应当能查询到一条记录");
            assertEquals(1L, rs.getLong("id"));
            assertEquals("ACTIVE", rs.getString(2));
            assertFalse(rs.next(), "只应写入一条记录");
        }
    }

    @Test
    @DisplayName("全小写枚举类型：写入 lowerstatus 列成功（大小写缺陷对照）")
    public void testWriteLowerCaseEnumType() throws Exception {
        writeWithPlugin(TABLE_LOWER_CASE, "ACTIVE");

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, status::text FROM " + TABLE_LOWER_CASE)) {
            assertTrue(rs.next(), "写入后应当能查询到一条记录");
            assertEquals(1L, rs.getLong("id"));
            assertEquals("ACTIVE", rs.getString(2));
            assertFalse(rs.next(), "只应写入一条记录");
        }
    }

    @Test
    @DisplayName("schema 限定混合大小写枚举类型：已带引号类型名不被重复加引号")
    public void testWriteSchemaQualifiedEnumType() throws Exception {
        writeWithPlugin(TABLE_SCHEMA_QUALIFIED, "ACTIVE");

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, status::text FROM " + TABLE_SCHEMA_QUALIFIED)) {
            assertTrue(rs.next(), "写入后应当能查询到一条记录");
            assertEquals(1L, rs.getLong("id"));
            assertEquals("ACTIVE", rs.getString(2));
            assertFalse(rs.next(), "只应写入一条记录");
        }
    }

    /**
     * 驱动真实插件类：PostgresqlWriter.Job 完成预处理/切分，PostgresqlWriter.Task 写入。
     * 写入失败会被 CommonRdbmsWriter 当作脏数据吞掉，这里用计数收集器保留错误信息并断言无脏数据。
     */
    private static void writeWithPlugin(String table, String status) {
        Configuration conf = Configuration.from("{"
                + "\"username\":\"" + USERNAME + "\","
                + "\"password\":\"" + PASSWORD + "\","
                + "\"column\":[\"id\",\"status\"],"
                + "\"batchSize\":1,"
                + "\"connection\":[{"
                + "\"jdbcUrl\":\"" + POSTGRESQL.getJdbcUrl() + "\","
                + "\"table\":[\"" + table + "\"]"
                + "}]}");

        PostgresqlWriter.Job job = new PostgresqlWriter.Job();
        job.setPluginJobConf(conf);
        job.init();
        job.prepare();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单表写入应当只切分出一个 Task");

        Record record = TestRecords.record();
        record.addColumn(new LongColumn(1L));
        record.addColumn(new StringColumn(status));

        TestCollectors.Counting collector = TestCollectors.counting();
        PostgresqlWriter.Task task = new PostgresqlWriter.Task();
        task.setPluginJobConf(slices.get(0));
        task.setTaskPluginCollector(collector);
        task.init();
        task.prepare();
        task.startWrite(TestRecords.receiver(Arrays.asList(record)));
        task.post();
        task.destroy();
        job.post();
        job.destroy();

        assertEquals(0, collector.getDirtyCount(),
                "写入不应产生脏数据: " + collector.getLastErrorMessage());
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(POSTGRESQL.getJdbcUrl(), USERNAME, PASSWORD);
    }
}
