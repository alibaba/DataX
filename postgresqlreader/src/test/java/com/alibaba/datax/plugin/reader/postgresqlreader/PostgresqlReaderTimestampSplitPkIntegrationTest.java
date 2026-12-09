package com.alibaba.datax.plugin.reader.postgresqlreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.reader.Key;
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
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PostgreSQL Reader 的 splitPk 时间类型集成测试（#201）：通过 Testcontainers 拉起真实 PostgreSQL，
 * 验证 timestamp/date 列作为 splitPk 时多分片读取不重不漏、末段上界保留真实 max、
 * 以及 null 值/空表/无 splitPk 的旧路径不变。
 *
 * 本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("PostgreSQL Reader timestamp/date splitPk 集成测试")
public class PostgresqlReaderTimestampSplitPkIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";

    private static final String TABLE_TS = "it_pg_ts_split";
    private static final String TABLE_TS_SUBSECOND = "it_pg_ts_subsecond";
    private static final String TABLE_DATE = "it_pg_date_split";
    private static final String TABLE_TS_NULL = "it_pg_ts_null";
    private static final String TABLE_TS_EMPTY = "it_pg_ts_empty";
    private static final String TABLE_TS_DUP = "it_pg_ts_dup";
    private static final String TABLE_TS_SAME = "it_pg_ts_same";
    private static final String TABLE_TS_SUBSPAN = "it_pg_ts_subspan";

    private static final List<String> COLUMNS = Arrays.asList("id", "created_at");
    private static final List<String> COLUMNS_DATE = Arrays.asList("id", "created_date");

    @Container
    private static final PostgreSQLContainer<?> POSTGRESQL = new PostgreSQLContainer<>("postgres:14.15")
            .withDatabaseName(DATABASE)
            .withUsername(USERNAME)
            .withPassword(PASSWORD);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS_SUBSECOND);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_DATE);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS_NULL);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS_EMPTY);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS_DUP);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS_SAME);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS_SUBSPAN);

            // 24 行，created_at 跨 23 天，便于切出多个分片
            statement.execute("CREATE TABLE " + TABLE_TS + " ("
                    + "id INTEGER NOT NULL PRIMARY KEY, created_at TIMESTAMP NOT NULL)");
            StringBuilder tsValues = new StringBuilder();
            for (int i = 0; i < 24; i++) {
                if (i > 0) {
                    tsValues.append(",");
                }
                tsValues.append("(").append(i + 1).append(",'2024-01-01 00:00:00'::timestamp + interval '")
                        .append(i).append(" day')");
            }
            statement.execute("INSERT INTO " + TABLE_TS + " VALUES " + tsValues);

            // 亚秒精度 max：10.250 / 10.500 两行若上界被秒级截断成 10 就会丢失
            statement.execute("CREATE TABLE " + TABLE_TS_SUBSECOND + " ("
                    + "id INTEGER NOT NULL PRIMARY KEY, created_at TIMESTAMP NOT NULL)");
            statement.execute("INSERT INTO " + TABLE_TS_SUBSECOND + " VALUES "
                    + "(1,'2024-01-01 00:00:00'),"
                    + "(2,'2024-01-01 00:00:05'),"
                    + "(3,'2024-01-01 00:00:10'),"
                    + "(4,'2024-01-01 00:00:10.250'),"
                    + "(5,'2024-01-01 00:00:10.500')");

            statement.execute("CREATE TABLE " + TABLE_DATE + " ("
                    + "id INTEGER NOT NULL PRIMARY KEY, created_date DATE NOT NULL)");
            StringBuilder dateValues = new StringBuilder();
            for (int i = 0; i < 10; i++) {
                if (i > 0) {
                    dateValues.append(",");
                }
                dateValues.append("(").append(i + 1).append(",'2024-01-01'::date + ").append(i).append(")");
            }
            statement.execute("INSERT INTO " + TABLE_DATE + " VALUES " + dateValues);

            statement.execute("CREATE TABLE " + TABLE_TS_NULL + " ("
                    + "id INTEGER NOT NULL PRIMARY KEY, created_at TIMESTAMP NULL)");
            statement.execute("INSERT INTO " + TABLE_TS_NULL + " VALUES "
                    + "(1,'2024-01-01 00:00:00'),(2,NULL),(3,'2024-01-05 00:00:00'),"
                    + "(4,NULL),(5,'2024-01-10 00:00:00'),(6,NULL)");

            statement.execute("CREATE TABLE " + TABLE_TS_EMPTY + " ("
                    + "id INTEGER NOT NULL PRIMARY KEY, created_at TIMESTAMP NOT NULL)");

            // 大量重复时间戳（同一时刻多行），且落在切分边界上，验证不重不漏
            statement.execute("CREATE TABLE " + TABLE_TS_DUP + " ("
                    + "id INTEGER NOT NULL PRIMARY KEY, created_at TIMESTAMP NOT NULL)");
            statement.execute("INSERT INTO " + TABLE_TS_DUP + " "
                    + "SELECT g, '2024-01-01 00:00:00'::timestamp + ((g - 1) / 5) * interval '2 second' "
                    + "FROM generate_series(1, 20) g");

            // 所有行时间戳相同（min==max），退化为单个闭区间
            statement.execute("CREATE TABLE " + TABLE_TS_SAME + " ("
                    + "id INTEGER NOT NULL PRIMARY KEY, created_at TIMESTAMP NOT NULL)");
            statement.execute("INSERT INTO " + TABLE_TS_SAME + " VALUES "
                    + "(1,'2024-01-01 00:00:00'),(2,'2024-01-01 00:00:00'),(3,'2024-01-01 00:00:00')");

            // 亚秒跨度（250ms）+ 大切分份数：秒级格式化后相邻端点重复，需去重且不重不漏
            statement.execute("CREATE TABLE " + TABLE_TS_SUBSPAN + " ("
                    + "id INTEGER NOT NULL PRIMARY KEY, created_at TIMESTAMP NOT NULL)");
            statement.execute("INSERT INTO " + TABLE_TS_SUBSPAN + " VALUES "
                    + "(1,'2024-01-01 00:00:00.000'),"
                    + "(2,'2024-01-01 00:00:00.050'),"
                    + "(3,'2024-01-01 00:00:00.100'),"
                    + "(4,'2024-01-01 00:00:00.150'),"
                    + "(5,'2024-01-01 00:00:00.200'),"
                    + "(6,'2024-01-01 00:00:00.250')");
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!POSTGRESQL.isRunning()) {
            return;
        }
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            // 切分/读取路径可能残留 idle in transaction 的连接持有表锁，
            // 先终止本库其它后端，避免 DROP TABLE 被锁阻塞而挂起。
            statement.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    + "WHERE datname = current_database() AND pid <> pg_backend_pid()");
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS_SUBSECOND);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_DATE);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS_NULL);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS_EMPTY);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS_DUP);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS_SAME);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_TS_SUBSPAN);
        }
    }

    @Test
    @DisplayName("timestamp splitPk 多分片：所有行不重不漏")
    public void testTimestampSplitPkReadsAllRowsExactlyOnce() {
        List<Configuration> slices = split(TABLE_TS, COLUMNS, "created_at", 4);
        assertTrue(slices.size() > 2, "timestamp splitPk 应当切出多个分片, 实际: " + slices.size());

        List<Record> records = readSlices(slices);
        assertIdsExactlyOnce(records, 24);
    }

    @Test
    @DisplayName("timestamp splitPk 亚秒精度 max：末段上界保留真实值，尾部行不丢失")
    public void testTimestampSplitPkKeepsSubSecondMax() {
        List<Configuration> slices = split(TABLE_TS_SUBSECOND, COLUMNS, "created_at", 4);
        List<Record> records = readSlices(slices);
        // id=4(10.250) 与 id=5(10.500) 落在 (秒级截断值 10, 真实 max 10.5] 区间，必须读到
        assertIdsExactlyOnce(records, 5);
    }

    @Test
    @DisplayName("date splitPk 多分片：所有行不重不漏")
    public void testDateSplitPkReadsAllRowsExactlyOnce() {
        List<Configuration> slices = split(TABLE_DATE, COLUMNS_DATE, "created_date", 4);
        assertTrue(slices.size() > 2, "date splitPk 应当切出多个分片, 实际: " + slices.size());

        List<Record> records = readSlices(slices);
        assertIdsExactlyOnce(records, 10);
    }

    @Test
    @DisplayName("timestamp splitPk 含 null 值：区间分片 + IS NULL 分片覆盖全部行")
    public void testTimestampSplitPkWithNullValues() {
        List<Configuration> slices = split(TABLE_TS_NULL, COLUMNS, "created_at", 4);
        List<Record> records = readSlices(slices);
        assertIdsExactlyOnce(records, 6);
    }

    @Test
    @DisplayName("空表 timestamp splitPk：min/max 为 null，退化为单分片旧路径")
    public void testEmptyTableTimestampSplitPkFallsBackToSingleSlice() {
        List<Configuration> slices = split(TABLE_TS_EMPTY, COLUMNS, "created_at", 4);
        assertEquals(1, slices.size(), "空表应当退化为单分片");
        assertEquals(0, readSlices(slices).size());
    }

    @Test
    @DisplayName("无 splitPk：单通道旧路径不变")
    public void testNoSplitPkKeepsSingleChannel() {
        List<Configuration> slices = split(TABLE_TS, COLUMNS, null, 4);
        assertEquals(1, slices.size(), "无 splitPk 应当单通道");
        assertIdsExactlyOnce(readSlices(slices), 24);
    }

    @Test
    @DisplayName("preCheck 接受 timestamp/date splitPk")
    public void testPreCheckAcceptsTimestampSplitPk() {
        Configuration jobConf = buildReaderConfiguration(TABLE_TS, COLUMNS, "created_at");
        CommonRdbmsReader.Job job = new CommonRdbmsReader.Job(DataBaseType.PostgreSQL);
        job.init(jobConf);
        // 不抛异常即说明 precheck 识别 timestamp 类型通过
        job.preCheck(jobConf, DataBaseType.PostgreSQL);
    }

    @Test
    @DisplayName("timestamp splitPk 大量重复值（含切分边界）：不重不漏")
    public void testTimestampSplitPkWithDuplicateValues() {
        // 每个时刻 5 行，其中 00:00:02 / 00:00:04 / 00:00:06 恰好落在切分边界上
        List<Configuration> slices = split(TABLE_TS_DUP, COLUMNS, "created_at", 4);
        assertTrue(slices.size() > 2, "重复值表仍应切出多个分片, 实际: " + slices.size());
        assertIdsExactlyOnce(readSlices(slices), 20);
    }

    @Test
    @DisplayName("timestamp splitPk min==max：退化为单个闭区间分片 + IS NULL")
    public void testTimestampSplitPkSameMinMax() {
        List<Configuration> slices = split(TABLE_TS_SAME, COLUMNS, "created_at", 4);
        // 1 个闭区间分片 + 1 个 IS NULL 分片
        assertEquals(2, slices.size(), "min==max 应退化为单区间 + null 分片");
        assertIdsExactlyOnce(readSlices(slices), 3);
    }

    @Test
    @DisplayName("timestamp splitPk 叠加 where：在过滤后的范围内不重不漏")
    public void testTimestampSplitPkWithWhere() {
        List<Configuration> slices = split(TABLE_TS, COLUMNS, "created_at", 4, "id >= 10");
        List<Record> records = readSlices(slices);
        assertEquals(15, records.size(), "where 过滤后应只读到 15 行");
        Map<Long, Integer> countById = new HashMap<Long, Integer>();
        for (Record record : records) {
            Long id = record.getColumn(0).asLong();
            Integer prev = countById.get(id);
            countById.put(id, prev == null ? 1 : prev + 1);
        }
        for (long id = 10; id <= 24; id++) {
            assertEquals(Integer.valueOf(1), countById.get(id), "id=" + id + " 应当只读到一次");
        }
        assertEquals(15, countById.size(), "不应读到 id<10 的行");
    }

    @Test
    @DisplayName("timestamp splitPk 亚秒跨度多切分点：去重后仍不重不漏")
    public void testTimestampSplitPkSubSecondSpan() {
        List<Configuration> slices = split(TABLE_TS_SUBSPAN, COLUMNS, "created_at", 8);
        assertIdsExactlyOnce(readSlices(slices), 6);
    }

    // ---------- helpers ----------

    private static void assertIdsExactlyOnce(List<Record> records, int expectedCount) {
        Map<Long, Integer> countById = new HashMap<Long, Integer>();
        for (Record record : records) {
            Long id = record.getColumn(0).asLong();
            Integer prev = countById.get(id);
            countById.put(id, prev == null ? 1 : prev + 1);
        }
        Set<Long> expectedIds = new HashSet<Long>();
        for (long i = 1; i <= expectedCount; i++) {
            expectedIds.add(i);
        }
        assertEquals(expectedIds, countById.keySet(), "读取到的 id 集合应当与预期完全一致（不漏）");
        for (Map.Entry<Long, Integer> entry : countById.entrySet()) {
            assertEquals(Integer.valueOf(1), entry.getValue(), "id=" + entry.getKey() + " 应当只读到一次（不重）");
        }
    }

    private static List<Configuration> split(String table, List<String> columns, String splitPk, int adviceNumber) {
        return split(table, columns, splitPk, adviceNumber, null);
    }

    private static List<Configuration> split(String table, List<String> columns, String splitPk,
                                             int adviceNumber, String where) {
        Configuration jobConf = buildReaderConfiguration(table, columns, splitPk);
        if (where != null) {
            jobConf.set(Key.WHERE, where);
        }
        CommonRdbmsReader.Job job = new CommonRdbmsReader.Job(DataBaseType.PostgreSQL);
        job.init(jobConf);
        return job.split(jobConf, adviceNumber);
    }

    private static List<Record> readSlices(List<Configuration> slices) {
        List<Record> all = new ArrayList<Record>();
        for (int i = 0; i < slices.size(); i++) {
            Configuration slice = slices.get(i);
            CommonRdbmsReader.Task task = new CommonRdbmsReader.Task(DataBaseType.PostgreSQL, 0, i);
            task.init(slice);
            CollectingRecordSender sender = new CollectingRecordSender();
            task.startRead(slice, sender, new NoDirtyRecordCollector(), 1000);
            task.post(slice);
            task.destroy(slice);
            all.addAll(sender.getRecords());
        }
        return all;
    }

    private static Configuration buildReaderConfiguration(String table, List<String> columns, String splitPk) {
        StringBuilder json = new StringBuilder();
        json.append("{")
                .append("\"username\":\"").append(USERNAME).append("\",")
                .append("\"password\":\"").append(PASSWORD).append("\",")
                .append("\"fetchSize\":1000,")
                .append("\"column\":[");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                json.append(",");
            }
            json.append("\"").append(columns.get(i)).append("\"");
        }
        json.append("],")
                .append("\"connection\":[{")
                .append("\"jdbcUrl\":[\"").append(POSTGRESQL.getJdbcUrl()).append("\"],")
                .append("\"table\":[\"").append(table).append("\"]")
                .append("}]");
        if (splitPk != null) {
            json.append(",\"splitPk\":\"").append(splitPk).append("\"");
        }
        json.append("}");
        return Configuration.from(json.toString());
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(POSTGRESQL.getJdbcUrl(), USERNAME, PASSWORD);
    }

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
        }

        @Override
        public void terminate() {
        }

        @Override
        public void shutdown() {
        }

        List<Record> getRecords() {
            return records;
        }
    }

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