package com.alibaba.datax.plugin.reader.mysqlreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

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

    /**
     * 使用 CommonRdbmsReader.Job 完成配置预处理与切分，再由 Task 真正读取数据。
     */
    private static List<Record> readTable(String table, List<String> columns, String where) {
        Configuration jobConf = buildReaderConfiguration(table, columns, where);

        CommonRdbmsReader.Job job = new CommonRdbmsReader.Job(DataBaseType.MySql);
        job.init(jobConf);
        List<Configuration> slices = job.split(jobConf, 1);
        assertEquals(1, slices.size(), "单表读取应当只切分出一个 Task");
        Configuration slice = slices.get(0);

        CommonRdbmsReader.Task task = new CommonRdbmsReader.Task(DataBaseType.MySql, 0, 1);
        task.init(slice);

        CollectingRecordSender sender = new CollectingRecordSender();
        TaskPluginCollector collector = new NoDirtyRecordCollector();
        task.startRead(slice, sender, collector, 1000);

        task.post(slice);
        task.destroy(slice);
        return sender.getRecords();
    }

    private static Configuration buildReaderConfiguration(String table, List<String> columns, String where) {
        StringBuilder json = new StringBuilder();
        json.append("{")
                .append("\"username\":\"").append(USERNAME).append("\",")
                .append("\"password\":\"").append(PASSWORD).append("\",")
                .append("\"column\":[");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                json.append(",");
            }
            json.append("\"").append(columns.get(i)).append("\"");
        }
        json.append("],")
                .append("\"connection\":[{")
                .append("\"jdbcUrl\":[\"").append(MYSQL.getJdbcUrl()).append("\"],")
                .append("\"table\":[\"").append(table).append("\"]")
                .append("}]");
        if (where != null) {
            json.append(",\"where\":\"").append(where).append("\"");
        }
        json.append("}");
        return Configuration.from(json.toString());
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

    /**
     * 严格收集器：任何一条记录被判为脏数据都立即失败，避免"处理失败但测试通过"。
     */
    private static final class NoDirtyRecordCollector extends TaskPluginCollector {
        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
            throw new AssertionError("读取出现脏数据: " + dirtyRecord + " | " + errorMessage, t);
        }

        @Override
        public void collectMessage(String key, String value) {
            // 集成测试不关心自定义消息
        }
    }

    /**
     * 仅用于在测试内收集 Reader 产出的 Record，不依赖 datax-core 的默认实现。
     */
    private static final class CollectingRecordSender implements RecordSender {

        private final List<Record> records = new ArrayList<Record>();

        @Override
        public Record createRecord() {
            return new TestRecord();
        }

        @Override
        public void sendToWriter(Record record) {
            records.add(record);
        }

        @Override
        public void flush() {
            // 测试中无需缓冲，直接忽略
        }

        @Override
        public void terminate() {
            // 测试中无需终止通知
        }

        @Override
        public void shutdown() {
            // 测试中无需关闭资源
        }

        List<Record> getRecords() {
            return records;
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