package com.alibaba.datax.plugin.reader.postgresqlreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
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
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PostgreSQL Reader 复杂类型的集成测试：通过 Testcontainers 拉起真实 PostgreSQL 实例，
 * 直接驱动 {@link PgCommonRdbmsReader.Task} 的读取路径，验证 uuid/json/jsonb/range/xml
 * 与数组（含逗号/引号/NULL 元素、嵌套、空数组）的读取结果与 NULL 行为。
 *
 * geometry/geography（PostGIS）的端到端读取由 PostgresqlWriterComplexTypeIntegrationTest
 * 中的 PG → PG 往返用例覆盖（需要带 PostGIS 的镜像）。
 *
 * 本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("PostgreSQL Reader 复杂类型真实数据库集成测试")
public class PostgresqlReaderComplexTypeIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";

    private static final String TABLE = "it_pg_reader_complex";

    private static final List<String> COLUMNS = Arrays.asList(
            "id", "uid", "doc", "raw_doc", "rng", "ts_rng", "x", "tags", "nums", "matrix");

    @Container
    private static final PostgreSQLContainer<?> POSTGRESQL = new PostgreSQLContainer<>("postgres:14.15")
            // 固定补丁版本，避免浮动 tag 在小版本间改变初始化脚本/默认参数
            .withDatabaseName(DATABASE)
            .withUsername(USERNAME)
            .withPassword(PASSWORD);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("CREATE TABLE " + TABLE + " ("
                    + "id INTEGER NOT NULL PRIMARY KEY,"
                    + "uid UUID,"
                    + "doc JSONB,"
                    + "raw_doc JSON,"
                    + "rng INT4RANGE,"
                    + "ts_rng TSTZRANGE,"
                    + "x XML,"
                    + "tags TEXT[],"
                    + "nums INT4[],"
                    + "matrix INT4[][]"
                    + ")");
            // 第 1 行：各复杂类型齐全；数组元素包含逗号、引号、NULL；嵌套数组
            statement.execute("INSERT INTO " + TABLE + " VALUES ("
                    + "1,"
                    + "'123e4567-e89b-12d3-a456-426614174000',"
                    + "'{\"a\":1,\"b\":[1,2]}'::jsonb,"
                    + "'{ \"k\" : \"v,w\" }'::json,"
                    + "'[1,5)'::int4range,"
                    + "'[2024-01-01 00:00:00+00,2024-06-01 00:00:00+00)'::tstzrange,"
                    + "'<a>1</a>'::xml,"
                    + "ARRAY['a,b', NULL, 'c\"d', ''],"
                    + "ARRAY[1, NULL, 3],"
                    + "ARRAY[[1,2],[3,NULL]]"
                    + ")");
            // 第 2 行：复杂类型列全部为 NULL；数组用空数组与含 NULL 的嵌套数组区分语义
            statement.execute("INSERT INTO " + TABLE + " VALUES ("
                    + "2, NULL, NULL, NULL, NULL, NULL, NULL,"
                    + "'{}'::text[], ARRAY[]::int4[], ARRAY[[NULL,NULL],[NULL,NULL]]::int4[]"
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
        }
    }

    @Test
    @DisplayName("复杂类型读取：uuid/json/jsonb/range/xml/数组映射正确，含逗号与 NULL 元素不损坏")
    public void testReadComplexTypes() throws Exception {
        List<Record> records = readTable();
        assertEquals(2, records.size());

        Record first = records.get(0);
        assertEquals(1L, first.getColumn(0).asLong().longValue());
        assertEquals("123e4567-e89b-12d3-a456-426614174000", first.getColumn(1).asString());
        // jsonb 服务端会规范化空白与键序
        assertEquals("{\"a\": 1, \"b\": [1, 2]}", first.getColumn(2).asString());
        // json 保留原文（含空格）
        assertEquals("{ \"k\" : \"v,w\" }", first.getColumn(3).asString());
        assertEquals("[1,5)", first.getColumn(4).asString());
        // tstzrange 的文本输出随服务端时区变化，契约是“与数据库自身文本表示一致”
        assertEquals(queryScalar("SELECT ts_rng::text FROM " + TABLE + " WHERE id = 1"),
                first.getColumn(5).asString());
        assertEquals("<a>1</a>", first.getColumn(6).asString());
        // 数组统一输出 JSON：逗号/引号/NULL/空串元素无损
        assertEquals("[\"a,b\",null,\"c\\\"d\",\"\"]", first.getColumn(7).asString());
        assertEquals("[1,null,3]", first.getColumn(8).asString());
        assertEquals("[[1,2],[3,null]]", first.getColumn(9).asString());

        Record second = records.get(1);
        assertEquals(2L, second.getColumn(0).asLong().longValue());
        for (int i = 1; i <= 6; i++) {
            assertNull(second.getColumn(i).getRawData(), "NULL 列应读取为 null，列下标 " + i);
        }
        // 空数组与 NULL 数组、含 NULL 元素的数组必须可区分
        assertEquals("[]", second.getColumn(7).asString());
        assertEquals("[]", second.getColumn(8).asString());
        assertEquals("[[null,null],[null,null]]", second.getColumn(9).asString());
    }

    /**
     * 使用 PgCommonRdbmsReader.Task 真正执行读取（与插件运行时同一条代码路径）。
     */
    private static List<Record> readTable() {
        Configuration slice = buildReaderConfiguration();

        PgCommonRdbmsReader.Task task = new PgCommonRdbmsReader.Task(DataBaseType.PostgreSQL, 0, 1);
        task.init(slice);

        CollectingRecordSender sender = new CollectingRecordSender();
        task.startRead(slice, sender, new NoDirtyRecordCollector(), 1000);

        task.post(slice);
        task.destroy(slice);
        return sender.getRecords();
    }

    private static Configuration buildReaderConfiguration() {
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
        return Configuration.from(json.toString());
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(POSTGRESQL.getJdbcUrl(), USERNAME, PASSWORD);
    }

    private static String queryScalar(String sql) throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            assertTrue(rs.next());
            return rs.getString(1);
        }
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