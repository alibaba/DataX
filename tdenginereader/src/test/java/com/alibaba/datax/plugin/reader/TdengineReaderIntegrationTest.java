package com.alibaba.datax.plugin.reader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TDengine Reader 的 Stage-2 集成测试：通过 Testcontainers 拉起真实的 TDengine 实例，
 * 直接驱动 {@link TDengineReader} 的 Job/Task 代码路径（Job.init/split + Task.init/startRead），
 * 验证列类型映射、where 过滤、beginDateTime/endDateTime 时间窗以及多表读取。
 *
 * <p>本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。</p>
 *
 * <p><b>关于连接方式</b>：TDengineReader 依赖的 {@code taos-jdbcdriver:2.0.39} 有两条连接路径：
 * 原生 JNI（{@code jdbc:TAOS://host:6030}）需要宿主机安装 libtaos.so；RESTful（{@code jdbc:TAOS-RS://host:6041}）
 * 是纯 Java 实现。宿主机没有 libtaos.so，且 2.0.39 的 REST 解析与 TDengine 3.0 的响应格式不兼容
 * （3.0 的 /rest/sql 不再返回 {@code status} 字段，驱动会 NPE），因此这里使用
 * {@code tdengine/tdengine:2.6.0.30} 镜像 + RESTful 端口 6041，走的是插件真实的 JDBC 代码路径。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("TDengine Reader 真实数据库集成测试")
public class TdengineReaderIntegrationTest {

    private static final String IMAGE = "tdengine/tdengine:2.6.0.30";
    /** TaosAdapter 的 RESTful 端口，taos-jdbcdriver 的 jdbc:TAOS-RS 走这个端口 */
    private static final int REST_PORT = 6041;

    private static final String DATABASE = "datax_it_reader";
    private static final String USERNAME = "root";
    private static final String PASSWORD = "taosdata";

    private static final String TABLE_TYPES = "it_reader_types";
    private static final String TABLE_WINDOW = "it_reader_window";
    private static final String TABLE_MULTI_A = "it_reader_multi_a";
    private static final String TABLE_MULTI_B = "it_reader_multi_b";

    /** 时间窗用例的基准时刻：2024-03-01T00:00:00Z（容器内 TDengine 时区为 UTC） */
    private static final long WINDOW_BASE_MILLIS = 1709251200000L;

    private static final List<String> COLUMNS_TYPES = Arrays.asList(
            "ts", "c_tiny", "c_small", "c_int", "c_big", "c_float", "c_double",
            "c_bool", "c_bin", "c_nchar");

    private static TimeZone originalTimeZone;

    @Container
    private static final GenericContainer<?> TDENGINE =
            new GenericContainer<>(DockerImageName.parse(IMAGE))
                    .withExposedPorts(REST_PORT)
                    .waitingFor(Wait.forLogMessage(".*TDengine is initialized successfully.*", 1)
                            .withStartupTimeout(Duration.ofMinutes(3)));

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        // 容器内 TDengine 使用 UTC，把 JVM 默认时区也设为 UTC，保证 TIMESTAMP 读回后的 epoch 与写入一致
        originalTimeZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));

        Class.forName("com.taosdata.jdbc.rs.RestfulDriver");
        try (Connection connection = openServerConnection();
             Statement statement = connection.createStatement()) {
            executeWithRetry(statement, "drop database if exists " + DATABASE);
            executeWithRetry(statement, "create database " + DATABASE);
            executeWithRetry(statement, "use " + DATABASE);

            executeWithRetry(statement, "create table " + TABLE_TYPES + " ("
                    + "ts timestamp,"
                    + "c_tiny tinyint,"
                    + "c_small smallint,"
                    + "c_int int,"
                    + "c_big bigint,"
                    + "c_float float,"
                    + "c_double double,"
                    + "c_bool bool,"
                    + "c_bin binary(20),"
                    + "c_nchar nchar(20)"
                    + ")");
            executeWithRetry(statement, "insert into " + TABLE_TYPES + " values "
                    + "(1709251201000, 1, 2, 3, 4000000000, 1.5, 2.25, true, 'bin-one', '北京一号')");
            executeWithRetry(statement, "insert into " + TABLE_TYPES + " values "
                    + "(1709251202000, -1, -2, -3, -4000000000, -1.5, -2.25, false, 'bin-two', '北京二号')");

            // 每秒一条、c_int = 秒序号，用于同时验证 where 与时间窗
            executeWithRetry(statement, "create table " + TABLE_WINDOW + " (ts timestamp, c_int int)");
            for (int second = 1; second <= 5; second++) {
                executeWithRetry(statement, "insert into " + TABLE_WINDOW + " values ("
                        + (WINDOW_BASE_MILLIS + second * 1000L) + ", " + second + ")");
            }

            executeWithRetry(statement, "create table " + TABLE_MULTI_A + " (ts timestamp, c_int int)");
            executeWithRetry(statement, "create table " + TABLE_MULTI_B + " (ts timestamp, c_int int)");
            executeWithRetry(statement, "insert into " + TABLE_MULTI_A + " values "
                    + "(1709251201000, 11) (1709251202000, 12)");
            executeWithRetry(statement, "insert into " + TABLE_MULTI_B + " values (1709251203000, 21)");
        }

        // TDengine 2.6 新建库/表后的首次写入与元数据同步存在短暂延迟，先等数据可见再开始用例
        awaitCount(TABLE_TYPES, 2);
        awaitCount(TABLE_WINDOW, 5);
        awaitCount(TABLE_MULTI_A, 2);
        awaitCount(TABLE_MULTI_B, 1);
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!TDENGINE.isRunning()) {
            return;
        }
        try (Connection connection = openServerConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("drop database if exists " + DATABASE);
        } finally {
            if (originalTimeZone != null) {
                TimeZone.setDefault(originalTimeZone);
            }
        }
    }

    /**
     * TDengine 刚启动时 mnode 可能还未选出 leader，DDL 会报 "Cluster not ready"，这里做有限次重试。
     */
    private static void executeWithRetry(Statement statement, String sql) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000L;
        while (true) {
            try {
                statement.execute(sql);
                return;
            } catch (SQLException e) {
                String message = e.getMessage();
                boolean notReady = message != null && message.contains("not ready");
                if (!notReady || System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(500L);
            }
        }
    }

    /**
     * 新建数据库/vnode 后的首次写入可能短暂不可见（查询会返回空结果），这里轮询等待期望行数。
     */
    private static void awaitCount(String table, int expected) throws Exception {
        String sql = "select count(*) from " + table;
        long deadline = System.currentTimeMillis() + 60_000L;
        int actual;
        while (true) {
            actual = 0;
            try (Connection connection = openConnection();
                 Statement statement = connection.createStatement();
                 ResultSet rs = statement.executeQuery(sql)) {
                if (rs.next()) {
                    actual = rs.getInt(1);
                }
            }
            if (actual == expected) {
                return;
            }
            if (System.currentTimeMillis() > deadline) {
                assertEquals(expected, actual, "等待数据可见超时: " + sql);
                return;
            }
            Thread.sleep(500L);
        }
    }

    @Test
    @DisplayName("全表读取：tinyint/smallint/int/bigint/float/double/bool/binary/nchar/timestamp 均映射为对应 DataX 列类型")
    public void testReadAllRowsWithTypeMapping() {
        List<Record> records = readTables(Arrays.asList(TABLE_TYPES), COLUMNS_TYPES, null, null, null);
        assertEquals(2, records.size(), "全表读取应返回两行数据");

        Map<Long, Record> byTs = indexByTimestamp(records);
        Record first = byTs.get(1709251201000L);
        assertNotNull(first, "应当读到第一行（ts=1709251201000）");
        assertEquals(COLUMNS_TYPES.size(), first.getColumnNumber());

        // 时间戳 -> DateColumn
        assertEquals(Column.Type.DATE, first.getColumn(0).getType());
        assertEquals(1709251201000L, first.getColumn(0).asDate().getTime());
        // tinyint/smallint/int/bigint -> LongColumn
        assertEquals(Column.Type.LONG, first.getColumn(1).getType());
        assertEquals(Long.valueOf(1L), first.getColumn(1).asLong());
        assertEquals(Long.valueOf(2L), first.getColumn(2).asLong());
        assertEquals(Long.valueOf(3L), first.getColumn(3).asLong());
        assertEquals(Long.valueOf(4000000000L), first.getColumn(4).asLong());
        // float/double -> DoubleColumn
        assertEquals(Column.Type.DOUBLE, first.getColumn(5).getType());
        assertEquals(1.5d, first.getColumn(5).asDouble(), 0.001d);
        assertEquals(2.25d, first.getColumn(6).asDouble(), 0.001d);
        // bool -> BoolColumn
        assertEquals(Column.Type.BOOL, first.getColumn(7).getType());
        assertTrue(first.getColumn(7).asBoolean());
        // binary -> BytesColumn
        assertEquals(Column.Type.BYTES, first.getColumn(8).getType());
        assertArrayEquals("bin-one".getBytes(), first.getColumn(8).asBytes());
        // nchar -> StringColumn（中文按 UTF-8 解码）
        assertEquals(Column.Type.STRING, first.getColumn(9).getType());
        assertEquals("北京一号", first.getColumn(9).asString());

        Record second = byTs.get(1709251202000L);
        assertNotNull(second, "应当读到第二行（ts=1709251202000）");
        assertEquals(Long.valueOf(-1L), second.getColumn(1).asLong());
        assertEquals(Long.valueOf(-4000000000L), second.getColumn(4).asLong());
        assertEquals(-1.5d, second.getColumn(5).asDouble(), 0.001d);
        assertEquals(Boolean.FALSE, second.getColumn(7).asBoolean());
        assertArrayEquals("bin-two".getBytes(), second.getColumn(8).asBytes());
        assertEquals("北京二号", second.getColumn(9).asString());
    }

    @Test
    @DisplayName("条件读取：where 过滤与 beginDateTime/endDateTime 时间窗共同生效（左闭右开）")
    public void testReadWithWhereAndDateTimeWindow() {
        // where 排除 c_int=1；时间窗 [00:00:03, 00:00:05) 排除第 2 秒与第 5 秒，最终只剩 c_int = 3、4
        List<Record> records = readTables(Arrays.asList(TABLE_WINDOW), Arrays.asList("ts", "c_int"),
                "c_int >= 2", "2024-03-01 00:00:03", "2024-03-01 00:00:05");

        assertEquals(2, records.size(), "where 与时间窗应当共同过滤掉其余行");
        Set<Long> values = new HashSet<Long>();
        for (Record record : records) {
            assertEquals(Column.Type.DATE, record.getColumn(0).getType());
            values.add(record.getColumn(1).asLong());
        }
        assertEquals(new HashSet<Long>(Arrays.asList(3L, 4L)), values);
    }

    @Test
    @DisplayName("多表读取：同一 connection 下的多张表由 split 生成单个 Task，读取结果累加")
    public void testReadMultipleTables() {
        List<Record> records = readTables(Arrays.asList(TABLE_MULTI_A, TABLE_MULTI_B),
                Arrays.asList("ts", "c_int"), null, null, null);

        assertEquals(3, records.size(), "两张表共 3 行数据都应被读取");
        Set<Long> values = new HashSet<Long>();
        for (Record record : records) {
            values.add(record.getColumn(1).asLong());
        }
        assertEquals(new HashSet<Long>(Arrays.asList(11L, 12L, 21L)), values);
    }

    /**
     * 使用 TDengineReader.Job 完成配置校验与切分，再由 Task 真正读取数据，返回收集到的 Record。
     */
    private static List<Record> readTables(List<String> tables, List<String> columns,
                                           String where, String beginDateTime, String endDateTime) {
        Configuration jobConf = buildReaderConfiguration(tables, columns, where, beginDateTime, endDateTime);

        TDengineReader.Job job = new TDengineReader.Job();
        job.setPluginJobConf(jobConf);
        job.init();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单个 jdbcUrl 应当只切分出一个 Task");
        Configuration slice = slices.get(0);

        TDengineReader.Task task = new TDengineReader.Task();
        task.setPluginJobConf(slice);
        task.init();
        CollectingRecordSender sender = new CollectingRecordSender();
        try {
            task.startRead(sender);
        } finally {
            task.destroy();
            job.destroy();
        }
        return sender.getRecords();
    }

    private static Configuration buildReaderConfiguration(List<String> tables, List<String> columns,
                                                          String where, String beginDateTime, String endDateTime) {
        StringBuilder json = new StringBuilder();
        json.append("{")
                .append("\"username\":\"").append(USERNAME).append("\",")
                .append("\"password\":\"").append(PASSWORD).append("\",")
                .append("\"column\":").append(toJsonArray(columns)).append(",")
                .append("\"connection\":[{")
                .append("\"jdbcUrl\":[\"").append(jdbcUrl()).append("\"],")
                .append("\"table\":").append(toJsonArray(tables))
                .append("}]");
        if (where != null) {
            json.append(",\"where\":\"").append(where).append("\"");
        }
        if (beginDateTime != null) {
            json.append(",\"beginDateTime\":\"").append(beginDateTime).append("\"");
        }
        if (endDateTime != null) {
            json.append(",\"endDateTime\":\"").append(endDateTime).append("\"");
        }
        json.append("}");
        return Configuration.from(json.toString());
    }

    private static String toJsonArray(List<String> values) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < values.size(); i++) {
            if (i > 0) {
                sb.append(",");
            }
            sb.append("\"").append(values.get(i)).append("\"");
        }
        return sb.append("]").toString();
    }

    private static Map<Long, Record> indexByTimestamp(List<Record> records) {
        Map<Long, Record> byTs = new HashMap<Long, Record>();
        for (Record record : records) {
            byTs.put(record.getColumn(0).asDate().getTime(), record);
        }
        return byTs;
    }

    /** 带库名的 JDBC URL，插件与断言查询共用 */
    private static String jdbcUrl() {
        return "jdbc:TAOS-RS://" + TDENGINE.getHost() + ":" + TDENGINE.getMappedPort(REST_PORT) + "/" + DATABASE;
    }

    /** 不带库名的 JDBC URL，用于建库/删库 */
    private static String serverUrl() {
        return "jdbc:TAOS-RS://" + TDENGINE.getHost() + ":" + TDENGINE.getMappedPort(REST_PORT);
    }

    private static Connection openConnection() throws SQLException {
        return DriverManager.getConnection(jdbcUrl(), USERNAME, PASSWORD);
    }

    private static Connection openServerConnection() throws SQLException {
        return DriverManager.getConnection(serverUrl(), USERNAME, PASSWORD);
    }

    /**
     * 仅用于在测试内收集 Reader 产出的 Record；Record 本身使用框架的 DefaultRecord。
     */
    private static final class CollectingRecordSender implements RecordSender {

        private final List<Record> records = new ArrayList<Record>();

        @Override
        public Record createRecord() {
            return new DefaultRecord();
        }

        @Override
        public void sendToWriter(Record record) {
            records.add(record);
        }

        @Override
        public void flush() {
            // 测试中无需缓冲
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
}