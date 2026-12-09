package com.alibaba.datax.plugin.writer.postgresqlwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.alibaba.datax.plugin.reader.postgresqlreader.PgCommonRdbmsReader;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PostgreSQL Writer 复杂类型的集成测试：通过 Testcontainers 拉起带 PostGIS 的真实
 * PostgreSQL 实例，直接驱动 {@link PgCommonWriter.Task} 的写入路径，验证
 * uuid/json/jsonb/xml/数组（含逗号/NULL 元素、嵌套、空数组）/geometry/geography 落库结果
 * （SRID 不丢），range 列明确报错，以及 PG → PG 经 {@link PgCommonRdbmsReader.Task}
 * 读出再写回的往返一致性。
 *
 * 本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("PostgreSQL Writer 复杂类型真实数据库集成测试")
public class PostgresqlWriterComplexTypeIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";

    private static final String TABLE = "it_pg_writer_complex";
    private static final String TABLE_RANGE = "it_pg_writer_range";

    private static final List<String> COLUMNS = Arrays.asList(
            "id", "uid", "doc", "tags", "nums", "matrix", "geom", "geog", "x");

    private static final String UUID_VALUE = "123e4567-e89b-12d3-a456-426614174000";
    private static final String JSONB_VALUE = "{\"a\": 1, \"b\": [1, 2]}";
    private static final String POINT_EWKT = "SRID=4326;POINT(1 2)";

    @Container
    private static final PostgreSQLContainer<?> POSTGRESQL =
            new PostgreSQLContainer<>(DockerImageName.parse("postgis/postgis:14-3.3")
                    .asCompatibleSubstituteFor("postgres"))
                    // 固定补丁版本，避免浮动 tag 在小版本间改变初始化脚本/默认参数
                    .withDatabaseName(DATABASE)
                    .withUsername(USERNAME)
                    .withPassword(PASSWORD)
                    // 与现有 PostgresqlWriter 集成测试一致：数值/布尔参数按 varchar 发送需要该参数
                    .withUrlParam("stringtype", "unspecified");

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE EXTENSION IF NOT EXISTS postgis");
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_RANGE);
            statement.execute("CREATE TABLE " + TABLE + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "uid UUID,"
                    + "doc JSONB,"
                    + "tags TEXT[],"
                    + "nums INT4[],"
                    + "matrix INT4[][],"
                    + "geom GEOMETRY(Point, 4326),"
                    + "geog GEOGRAPHY(Point, 4326),"
                    + "x XML"
                    + ")");
            statement.execute("CREATE TABLE " + TABLE_RANGE + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "rng INT4RANGE"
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
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_RANGE);
        }
    }

    @Test
    @DisplayName("复杂类型写入：uuid/jsonb/数组/geometry/geography/xml 落库正确，SRID 保留")
    public void testWriteComplexTypes() throws Exception {
        Record first = new TestRecord();
        first.addColumn(new LongColumn(1L));
        first.addColumn(new StringColumn(UUID_VALUE));
        first.addColumn(new StringColumn(JSONB_VALUE));
        first.addColumn(new StringColumn("[\"a,b\",null,\"c\\\"d\",\"\"]"));
        first.addColumn(new StringColumn("[1,null,3]"));
        first.addColumn(new StringColumn("[[1,2],[3,null]]"));
        first.addColumn(new StringColumn(POINT_EWKT));
        first.addColumn(new StringColumn(POINT_EWKT));
        first.addColumn(new StringColumn("<a>1</a>"));

        Record second = new TestRecord();
        second.addColumn(new LongColumn(2L));
        for (int i = 1; i < COLUMNS.size(); i++) {
            second.addColumn(new StringColumn((String) null));
        }

        Record third = new TestRecord();
        third.addColumn(new LongColumn(3L));
        third.addColumn(new StringColumn((String) null));
        third.addColumn(new StringColumn((String) null));
        third.addColumn(new StringColumn("[]"));
        third.addColumn(new StringColumn("[]"));
        third.addColumn(new StringColumn("[[null,null],[null,null]]"));
        third.addColumn(new StringColumn((String) null));
        third.addColumn(new StringColumn((String) null));
        third.addColumn(new StringColumn((String) null));

        write(TABLE, Arrays.asList(first, second, third), new NoDirtyRecordCollector());

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT id, uid::text, doc::text,"
                     + " tags::text, nums::text, matrix::text,"
                     + " ST_AsEWKT(geom), ST_AsEWKT(geog), x::text"
                     + " FROM " + TABLE + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong(1));
            assertEquals(UUID_VALUE, rs.getString(2));
            assertEquals(JSONB_VALUE, rs.getString(3));
            // 含逗号/引号/NULL/空串的元素在数据库侧原样保留
            assertEquals("{\"a,b\",NULL,\"c\\\"d\",\"\"}", rs.getString(4));
            assertEquals("{1,NULL,3}", rs.getString(5));
            assertEquals("{{1,2},{3,NULL}}", rs.getString(6));
            assertEquals(POINT_EWKT, rs.getString(7));
            assertEquals(POINT_EWKT, rs.getString(8));
            assertEquals("<a>1</a>", rs.getString(9));

            assertTrue(rs.next());
            assertEquals(2L, rs.getLong(1));
            for (int i = 2; i <= 9; i++) {
                assertNull(rs.getString(i), "NULL 应写入目标列 NULL，列下标 " + i);
                assertTrue(rs.wasNull());
            }

            assertTrue(rs.next());
            assertEquals(3L, rs.getLong(1));
            // 空数组与 NULL、含 NULL 元素的数组必须可区分
            assertEquals("{}", rs.getString(4));
            assertEquals("{}", rs.getString(5));
            assertEquals("{{NULL,NULL},{NULL,NULL}}", rs.getString(6));

            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("PG → PG 往返：经 Reader 读出的复杂类型 Record 写回同构表后数据语义不变")
    public void testRoundTripThroughReader() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DELETE FROM " + TABLE);
            statement.execute("INSERT INTO " + TABLE + " VALUES ("
                    + "10,"
                    + "'" + UUID_VALUE + "',"
                    + "'{\"a\":1,\"b\":[1,2]}'::jsonb,"
                    + "ARRAY['a,b', NULL, 'c\"d', ''],"
                    + "ARRAY[1, NULL, 3],"
                    + "ARRAY[[1,2],[3,NULL]],"
                    + "ST_GeomFromEWKT('" + POINT_EWKT + "'),"
                    + "ST_GeomFromEWKT('" + POINT_EWKT + "'),"
                    + "'<a>1</a>'::xml"
                    + ")");
            statement.execute("INSERT INTO " + TABLE + " VALUES (11, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)");
        }

        // 与插件运行时同一条读取路径
        List<Record> records = readTable();
        assertEquals(2, records.size());
        assertEquals("[\"a,b\",null,\"c\\\"d\",\"\"]", records.get(0).getColumn(3).asString());
        assertEquals(POINT_EWKT, records.get(0).getColumn(6).asString());
        assertEquals(POINT_EWKT, records.get(0).getColumn(7).asString());
        assertNull(records.get(1).getColumn(3).getRawData());

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DELETE FROM " + TABLE);
        }

        write(TABLE, records, new NoDirtyRecordCollector());

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT id, uid::text, doc::text,"
                     + " tags::text, nums::text, matrix::text,"
                     + " ST_AsEWKT(geom), ST_AsEWKT(geog), x::text"
                     + " FROM " + TABLE + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(10L, rs.getLong(1));
            assertEquals(UUID_VALUE, rs.getString(2));
            assertEquals(JSONB_VALUE, rs.getString(3));
            assertEquals("{\"a,b\",NULL,\"c\\\"d\",\"\"}", rs.getString(4));
            assertEquals("{1,NULL,3}", rs.getString(5));
            assertEquals("{{1,2},{3,NULL}}", rs.getString(6));
            assertEquals(POINT_EWKT, rs.getString(7));
            assertEquals(POINT_EWKT, rs.getString(8));
            assertEquals("<a>1</a>", rs.getString(9));

            assertTrue(rs.next());
            assertEquals(11L, rs.getLong(1));
            for (int i = 2; i <= 9; i++) {
                assertNull(rs.getString(i), "往返后 NULL 仍应为 NULL，列下标 " + i);
            }
            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("range 列写入：任务明确报错，不落任何数据")
    public void testRangeColumnRejected() throws Exception {
        Record record = new TestRecord();
        record.addColumn(new LongColumn(1L));
        record.addColumn(new StringColumn("[1,5)"));

        Configuration slice = buildWriterSlice(TABLE_RANGE, Arrays.asList("id", "rng"));
        PgCommonWriter.Task task = new PgCommonWriter.Task(slice);
        task.init(slice);
        task.prepare(slice);

        List<String> dirtyMessages = new ArrayList<String>();
        TaskPluginCollector dirtyRecorder = new TaskPluginCollector() {
            @Override
            public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
                dirtyMessages.add(String.valueOf(t));
            }

            @Override
            public void collectMessage(String key, String value) {
                // 集成测试不关心自定义消息
            }
        };

        // range 不支持属于配置级错误：DataXException 直接上抛使任务失败，而不是静默写脏数据
        DataXException exception = assertThrows(DataXException.class,
                () -> task.startWrite(new ListRecordReceiver(Arrays.asList(record)), slice, dirtyRecorder));
        assertTrue(String.valueOf(exception.getMessage()).contains("range"), exception.getMessage());
        assertTrue(String.valueOf(exception.getMessage()).contains("暂不支持"), exception.getMessage());
        assertTrue(String.valueOf(exception.getMessage()).contains("int4range"), exception.getMessage());
        assertTrue(dirtyMessages.isEmpty(), "不应走到单行脏数据回收路径");

        task.post(slice);
        task.destroy(slice);

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + TABLE_RANGE)) {
            assertTrue(rs.next());
            assertEquals(0L, rs.getLong(1), "range 写入被拒绝后不应落任何数据");
        }
    }

    /**
     * 使用 PgCommonWriter.Task 真正执行写入（与插件运行时同一条代码路径）。
     */
    private static void write(String table, List<Record> records, TaskPluginCollector collector) {
        Configuration slice = buildWriterSlice(table, COLUMNS);

        PgCommonWriter.Task task = new PgCommonWriter.Task(slice);
        task.init(slice);
        task.prepare(slice);
        task.startWrite(new ListRecordReceiver(records), slice, collector);
        task.post(slice);
        task.destroy(slice);
    }

    private static Configuration buildWriterSlice(String table, List<String> columns) {
        StringBuilder json = new StringBuilder();
        json.append("{")
                .append("\"username\":\"").append(USERNAME).append("\",")
                .append("\"password\":\"").append(PASSWORD).append("\",")
                .append("\"jdbcUrl\":\"").append(POSTGRESQL.getJdbcUrl()).append("\",")
                .append("\"table\":\"").append(table).append("\",")
                .append("\"column\":[");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                json.append(",");
            }
            json.append("\"").append(columns.get(i)).append("\"");
        }
        json.append("],")
                .append("\"batchSize\":2,")
                // 与插件运行时一致：单表任务，由 Job.init 预置的 insert 模板
                .append("\"tableNumber\":1,")
                .append("\"insertOrReplaceTemplate\":\"insert INTO %s (")
                .append(String.join(",", columns)).append(") VALUES(");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                json.append(",");
            }
            json.append("?");
        }
        json.append(")\"")
                .append("}");
        return Configuration.from(json.toString());
    }

    /**
     * 使用 PgCommonRdbmsReader.Task 真正执行读取。
     */
    private static List<Record> readTable() {
        StringBuilder json = new StringBuilder();
        json.append("{")
                .append("\"username\":\"").append(USERNAME).append("\",")
                .append("\"password\":\"").append(PASSWORD).append("\",")
                .append("\"fetchSize\":1000,")
                .append("\"jdbcUrl\":\"").append(POSTGRESQL.getJdbcUrl()).append("\",")
                .append("\"table\":\"").append(TABLE).append("\",")
                .append("\"querySql\":\"SELECT ").append(String.join(", ", COLUMNS))
                .append(" FROM ").append(TABLE).append(" ORDER BY id\"")
                .append("}");
        Configuration slice = Configuration.from(json.toString());

        PgCommonRdbmsReader.Task task = new PgCommonRdbmsReader.Task(DataBaseType.PostgreSQL, 0, 1);
        task.init(slice);
        CollectingRecordSender sender = new CollectingRecordSender();
        task.startRead(slice, sender, new NoDirtyRecordCollector(), 1000);
        task.post(slice);
        task.destroy(slice);
        return sender.getRecords();
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(POSTGRESQL.getJdbcUrl(), USERNAME, PASSWORD);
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