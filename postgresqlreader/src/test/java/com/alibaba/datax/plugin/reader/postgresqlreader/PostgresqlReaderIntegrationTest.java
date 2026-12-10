package com.alibaba.datax.plugin.reader.postgresqlreader;

import com.alibaba.datax.common.element.Record;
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
import java.sql.Statement;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * PostgreSQL Reader 的 Stage-2 集成测试：通过 Testcontainers 拉起真实 PostgreSQL 实例，
 * 直接驱动 CommonRdbmsReader 的 Job/Task 代码路径，验证全表读取与 where 过滤读取。
 *
 * 本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("PostgreSQL Reader 真实数据库集成测试")
public class PostgresqlReaderIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";

    private static final String TABLE_ALL = "it_pg_reader_all";
    private static final String TABLE_WHERE = "it_pg_reader_where";

    private static final List<String> COLUMNS_ALL = Arrays.asList(
            "id", "name", "score", "enabled", "created_at");
    private static final List<String> COLUMNS_WHERE = Arrays.asList("id", "name");

    @Container
    private static final PostgreSQLContainer<?> POSTGRESQL = DataxContainers.postgres(DATABASE);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE_ALL);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_WHERE);

            statement.execute("CREATE TABLE " + TABLE_ALL + " ("
                    + "id INTEGER NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score NUMERIC(10,2) NOT NULL,"
                    + "enabled BOOLEAN NOT NULL,"
                    + "created_at DATE NOT NULL"
                    + ")");
            statement.execute("INSERT INTO " + TABLE_ALL + " VALUES "
                    + "(1,'Alice',95.50,TRUE,'2024-01-15'),"
                    + "(2,'Bob',88.25,FALSE,'2024-02-20'),"
                    + "(3,'Cara',70.00,TRUE,'2024-03-25')");

            statement.execute("CREATE TABLE " + TABLE_WHERE + " ("
                    + "id INTEGER NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL"
                    + ")");
            statement.execute("INSERT INTO " + TABLE_WHERE + " VALUES "
                    + "(1,'one'),(2,'two'),(3,'three'),(4,'four')");
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!POSTGRESQL.isRunning()) {
            return;
        }
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE_ALL);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_WHERE);
        }
    }

    @Test
    @DisplayName("全表读取：返回所有行，并正确映射字符串/数值/布尔/日期列")
    public void testReadAllRows() {
        List<Record> records = readTable(TABLE_ALL, COLUMNS_ALL, null);
        assertEquals(3, records.size());

        Map<Long, Record> recordsById = indexById(records);
        assertEquals(new HashSet<Long>(Arrays.asList(1L, 2L, 3L)), recordsById.keySet());

        Record first = recordsById.get(1L);
        assertNotNull(first);
        assertEquals(5, first.getColumnNumber());
        assertEquals("Alice", first.getColumn(1).asString());
        assertEquals(95.5d, first.getColumn(2).asDouble(), 0.001d);
        assertEquals(Boolean.TRUE, first.getColumn(3).asBoolean());
        assertNotNull(first.getColumn(4).asDate());

        assertEquals("Bob", recordsById.get(2L).getColumn(1).asString());
        assertEquals("Cara", recordsById.get(3L).getColumn(1).asString());
    }

    @Test
    @DisplayName("where 过滤读取：只返回满足条件的主键行")
    public void testReadWithWhereFilter() {
        List<Record> records = readTable(TABLE_WHERE, COLUMNS_WHERE, "id >= 3");
        assertEquals(2, records.size());

        Map<Long, Record> recordsById = indexById(records);
        assertEquals(new HashSet<Long>(Arrays.asList(3L, 4L)), recordsById.keySet());
        assertEquals("three", recordsById.get(3L).getColumn(1).asString());
        assertEquals("four", recordsById.get(4L).getColumn(1).asString());
    }

    /**
     * 使用 CommonRdbmsReader.Job 完成配置预处理与切分，再由 Task 真正读取数据，无脏数据即通过。
     */
    private static List<Record> readTable(String table, List<String> columns, String where) {
        RdbmsConfigBuilder builder = RdbmsConfigBuilder.reader()
                .username(USERNAME).password(PASSWORD)
                .jdbcUrl(POSTGRESQL.getJdbcUrl())
                .table(table)
                .columns(columns);
        if (where != null) {
            builder.where(where);
        }
        Configuration jobConf = builder.build();
        return RdbmsTestHarness.read(DataBaseType.PostgreSQL, jobConf);
    }

    private static Map<Long, Record> indexById(List<Record> records) {
        Map<Long, Record> recordsById = new HashMap<Long, Record>();
        for (Record record : records) {
            recordsById.put(record.getColumn(0).asLong(), record);
        }
        return recordsById;
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(POSTGRESQL.getJdbcUrl(), USERNAME, PASSWORD);
    }
}