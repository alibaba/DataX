package com.alibaba.datax.plugin.reader.mysqlreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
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
import java.sql.Statement;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MySQL Reader 的 Stage-2 集成测试：通过 Testcontainers 拉起真实 MySQL 实例，
 * 直接驱动 CommonRdbmsReader 的 Job/Task 代码路径，验证全表读取与 where 过滤读取。
 *
 * 本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("MySQL Reader 真实数据库集成测试")
public class MysqlReaderIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";

    private static final String TABLE_ALL = "it_mysql_reader_all";
    private static final String TABLE_WHERE = "it_mysql_reader_where";

    private static final List<String> COLUMNS_ALL = Arrays.asList(
            "id", "name", "score", "enabled", "created_at");
    private static final List<String> COLUMNS_WHERE = Arrays.asList("id", "name");

    @Container
    private static final MySQLContainer<?> MYSQL = DataxContainers.mysql(DATABASE);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE_ALL);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_WHERE);

            statement.execute("CREATE TABLE " + TABLE_ALL + " ("
                    + "id INT NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score DECIMAL(10,2) NOT NULL,"
                    + "enabled TINYINT(1) NOT NULL,"
                    + "created_at DATE NOT NULL"
                    + ") DEFAULT CHARSET=utf8mb4");
            statement.execute("INSERT INTO " + TABLE_ALL + " VALUES "
                    + "(1,'Alice',95.50,1,'2024-01-15'),"
                    + "(2,'Bob',88.25,0,'2024-02-20'),"
                    + "(3,'Cara',70.00,1,'2024-03-25')");

            statement.execute("CREATE TABLE " + TABLE_WHERE + " ("
                    + "id INT NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL"
                    + ") DEFAULT CHARSET=utf8mb4");
            statement.execute("INSERT INTO " + TABLE_WHERE + " VALUES "
                    + "(1,'one'),(2,'two'),(3,'three'),(4,'four')");
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!MYSQL.isRunning()) {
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
        // TINYINT(1) 在 DataX 中按 LongColumn 读取
        assertEquals(Long.valueOf(1L), first.getColumn(3).asLong());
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

    @Test
    @DisplayName("connection 级双账号：两个受限用户各读各表，账号串用即失败")
    public void testReadWithPerConnectionCredentials() throws Exception {
        // 建两个受限用户需要 CREATE USER 权限，用容器 root 账号（datax 用户只有库级权限）。
        // MySQLContainer 把 MYSQL_ROOT_PASSWORD 设为与测试账号同密码（反编译 1.20.6 核实）。
        try (Connection root = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), "root", PASSWORD);
             Statement statement = root.createStatement()) {
            statement.execute("CREATE USER IF NOT EXISTS 'dx_r1'@'%' IDENTIFIED BY 'dx_r1_pwd'");
            statement.execute("CREATE USER IF NOT EXISTS 'dx_r2'@'%' IDENTIFIED BY 'dx_r2_pwd'");
            statement.execute("GRANT SELECT ON " + DATABASE + "." + TABLE_ALL + " TO 'dx_r1'@'%'");
            statement.execute("GRANT SELECT ON " + DATABASE + "." + TABLE_WHERE + " TO 'dx_r2'@'%'");
        }
        try {
            Configuration jobConf = Configuration.from("{\"column\":[\"id\",\"name\"],\"connection\":["
                    + "{\"jdbcUrl\":[\"" + MYSQL.getJdbcUrl() + "\"],\"table\":[\"" + TABLE_ALL + "\"],"
                    + "\"username\":\"dx_r1\",\"password\":\"dx_r1_pwd\"},"
                    + "{\"jdbcUrl\":[\"" + MYSQL.getJdbcUrl() + "\"],\"table\":[\"" + TABLE_WHERE + "\"],"
                    + "\"username\":\"dx_r2\",\"password\":\"dx_r2_pwd\"}"
                    + "]}");
            List<Record> records = RdbmsTestHarness.read(DataBaseType.MySql, jobConf, 2, 1000);
            // TABLE_ALL 3 行（id 1-3）+ TABLE_WHERE 4 行（id 1-4）；按表区分断言名字
            assertEquals(7, records.size());
            Set<String> names = new HashSet<String>();
            for (Record record : records) {
                names.add(record.getColumn(1).asString());
            }
            assertEquals(new HashSet<String>(Arrays.asList(
                    "Alice", "Bob", "Cara", "one", "two", "three", "four")), names);
        } finally {
            try (Connection root = DriverManager.getConnection(
                    MYSQL.getJdbcUrl(), "root", PASSWORD);
                 Statement statement = root.createStatement()) {
                statement.execute("DROP USER IF EXISTS 'dx_r1'@'%'");
                statement.execute("DROP USER IF EXISTS 'dx_r2'@'%'");
            }
        }
    }

    @Test
    @DisplayName("混用（外层 + connection 内账号）：预处理即报错，定位 connection[1]")
    public void testMixedRootAndConnectionCredentialsRejected() {
        Configuration jobConf = RdbmsConfigBuilder.reader()
                .username(USERNAME).password(PASSWORD)
                .jdbcUrl(MYSQL.getJdbcUrl())
                .table(TABLE_WHERE)
                .columns(COLUMNS_WHERE)
                .build();
        // 第二个 connection 再配一对账号 → 二选一冲突。
        // 用 Configuration 而非裸 Map：下游对每个元素做 Configuration.from(elem.toString())，
        // 裸 HashMap.toString() 不是合法 JSON（键无引号）。
        List<Object> conns = jobConf.getList("connection", Object.class);
        Configuration conn2 = Configuration.newDefault();
        conn2.set("jdbcUrl", Arrays.asList(MYSQL.getJdbcUrl()));
        conn2.set("table", Arrays.asList(TABLE_ALL));
        conn2.set("username", "dx_r1");
        conn2.set("password", "dx_r1_pwd");
        conns.add(conn2);
        jobConf.set("connection", conns);
        DataXException e = assertThrows(DataXException.class,
                () -> RdbmsTestHarness.read(DataBaseType.MySql, jobConf));
        assertTrue(e.getMessage().contains("connection[1]"),
                "报错应定位到混用的 connection[1]: " + e.getMessage());
        assertTrue(e.getMessage().contains("二选一"), e.getMessage());
    }

    /**
     * 使用 CommonRdbmsReader.Job 完成配置预处理与切分，再由 Task 真正读取数据，无脏数据即通过。
     */
    private static List<Record> readTable(String table, List<String> columns, String where) {
        RdbmsConfigBuilder builder = RdbmsConfigBuilder.reader()
                .username(USERNAME).password(PASSWORD)
                .jdbcUrl(MYSQL.getJdbcUrl())
                .table(table)
                .columns(columns);
        if (where != null) {
            builder.where(where);
        }
        Configuration jobConf = builder.build();
        return RdbmsTestHarness.read(DataBaseType.MySql, jobConf);
    }

    private static Map<Long, Record> indexById(List<Record> records) {
        Map<Long, Record> recordsById = new HashMap<Long, Record>();
        for (Record record : records) {
            recordsById.put(record.getColumn(0).asLong(), record);
        }
        return recordsById;
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(MYSQL.getJdbcUrl(), USERNAME, PASSWORD);
    }
}