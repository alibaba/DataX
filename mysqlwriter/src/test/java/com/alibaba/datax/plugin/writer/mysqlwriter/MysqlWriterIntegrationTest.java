package com.alibaba.datax.plugin.writer.mysqlwriter;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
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
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
    private static final MySQLContainer<?> MYSQL = new MySQLContainer<>("mysql:8.0.36")
            .withDatabaseName(DATABASE)
            .withUsername(USERNAME)
            .withPassword(PASSWORD)
            .withCommand("--character-set-server=utf8mb4",
                    "--default-authentication-plugin=mysql_native_password")
            .withUrlParam("useSSL", "false")
            .withUrlParam("allowPublicKeyRetrieval", "true")
            .withUrlParam("serverTimezone", "UTC")
            .withUrlParam("characterEncoding", "utf8")
            // 显式设置 socketTimeout/connectTimeout：DataX 默认 socketTimeout 为 172800s，
            // 一旦 CI 上容器变慢或半死，用例会一直挂到 job 超时，无法定位问题。
            .withUrlParam("socketTimeout", "60000")
            .withUrlParam("connectTimeout", "30000");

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
        Record record = new TestRecord();
        record.addColumn(new LongColumn(1L));
        record.addColumn(new StringColumn("Alice"));
        record.addColumn(new DoubleColumn(95.5d));
        record.addColumn(new BoolColumn(true));
        record.addColumn(new DateColumn(java.sql.Date.valueOf("2024-01-15")));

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
            Record record = new TestRecord();
            record.addColumn(new LongColumn((long) i));
            record.addColumn(new StringColumn("batch-" + i));
            record.addColumn(new DoubleColumn(i * 10.5d));
            record.addColumn(new BoolColumn(i % 2 == 1));
            record.addColumn(new DateColumn(java.sql.Date.valueOf("2024-04-0" + i)));
            records.add(record);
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
     * 使用 CommonRdbmsWriter.Job 完成配置预处理、preSql 执行与切分，再由 Task 真正写入数据。
     */
    private static void write(String table, int batchSize, String preSql, List<Record> records) {
        Configuration jobConf = buildWriterConfiguration(table, batchSize, preSql);

        CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(DataBaseType.MySql);
        job.init(jobConf);
        job.prepare(jobConf);

        List<Configuration> slices = job.split(jobConf, 1);
        assertEquals(1, slices.size(), "单表写入应当只切分出一个 Task");
        Configuration slice = slices.get(0);

        CommonRdbmsWriter.Task task = new CommonRdbmsWriter.Task(DataBaseType.MySql);
        task.init(slice);
        task.prepare(slice);
        task.startWrite(new ListRecordReceiver(records), slice, new NoDirtyRecordCollector());

        task.post(slice);
        task.destroy(slice);
        job.post(jobConf);
        job.destroy(jobConf);
    }

    private static Configuration buildWriterConfiguration(String table, int batchSize, String preSql) {
        StringBuilder json = new StringBuilder();
        json.append("{")
                .append("\"username\":\"").append(USERNAME).append("\",")
                .append("\"password\":\"").append(PASSWORD).append("\",")
                .append("\"column\":[");
        for (int i = 0; i < COLUMNS.size(); i++) {
            if (i > 0) {
                json.append(",");
            }
            json.append("\"").append(COLUMNS.get(i)).append("\"");
        }
        json.append("],")
                .append("\"batchSize\":").append(batchSize).append(",")
                .append("\"writeMode\":\"insert\",")
                .append("\"connection\":[{")
                .append("\"jdbcUrl\":\"").append(MYSQL.getJdbcUrl()).append("\",")
                .append("\"table\":[\"").append(table).append("\"]")
                .append("}]");
        if (preSql != null) {
            json.append(",\"preSql\":[\"").append(preSql).append("\"]");
        }
        json.append("}");
        return Configuration.from(json.toString());
    }

    /**
     * 严格收集器：任何一条记录被判为脏数据都立即失败，避免"处理失败但测试通过"。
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

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(MYSQL.getJdbcUrl(), USERNAME, PASSWORD);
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