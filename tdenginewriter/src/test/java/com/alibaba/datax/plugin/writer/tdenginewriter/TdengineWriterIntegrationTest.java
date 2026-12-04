package com.alibaba.datax.plugin.writer.tdenginewriter;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.BytesColumn;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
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
import java.sql.Timestamp;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TDengine Writer 的 Stage-2 集成测试：通过 Testcontainers 拉起真实的 TDengine 实例，
 * 直接驱动 {@link TDengineWriter} 的 Job/Task 代码路径（Job.init/split + Task.init/startWrite），
 * 覆盖普通表写入、超级表按 tbname 自动建子表、以及已有子表写入三条真实分支。
 *
 * <p>本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。</p>
 *
 * <p><b>关于连接方式</b>：插件依赖的 {@code taos-jdbcdriver:2.0.39} 有两条连接路径：
 * 原生 JNI（{@code jdbc:TAOS://host:6030}）需要宿主机 libtaos.so；RESTful（{@code jdbc:TAOS-RS://host:6041}）
 * 是纯 Java 实现。宿主机没有 libtaos.so，且 2.0.39 的 REST 解析与 TDengine 3.0 的响应格式不兼容
 * （3.0 的 /rest/sql 不再返回 {@code status} 字段，驱动会 NPE），因此这里使用
 * {@code tdengine/tdengine:2.6.0.30} 镜像 + RESTful 端口 6041，走的是插件真实的 JDBC 代码路径。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("TDengine Writer 真实数据库集成测试")
public class TdengineWriterIntegrationTest {

    private static final String IMAGE = "tdengine/tdengine:2.6.0.30";
    /** TaosAdapter 的 RESTful 端口，taos-jdbcdriver 的 jdbc:TAOS-RS 走这个端口 */
    private static final int REST_PORT = 6041;

    private static final String DATABASE = "datax_it_writer";
    private static final String USERNAME = "root";
    private static final String PASSWORD = "taosdata";

    private static final String TABLE_NORMAL = "it_writer_normal";
    private static final String STABLE = "it_writer_stable";
    /** 子表写入用例专用的超级表，避免与“自动建子表”用例相互影响 */
    private static final String STABLE_SUB = "it_writer_stable_sub";
    private static final String SUB_TABLE = "it_writer_sub";

    private static final long BASE_MILLIS = 1709251200000L;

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

            // 普通表：覆盖 int/bigint/double/bool/nchar/binary/timestamp 的下发
            executeWithRetry(statement, "create table " + TABLE_NORMAL + " ("
                    + "ts timestamp,"
                    + "c_int int,"
                    + "c_big bigint,"
                    + "c_double double,"
                    + "c_bool bool,"
                    + "c_nchar nchar(20),"
                    + "c_bin binary(20)"
                    + ")");

            // 超级表：column 中含 tbname 时由 writer 自动建子表
            executeWithRetry(statement, "create stable " + STABLE
                    + " (ts timestamp, temperature int, humidity double) tags (device_id nchar(20))");

            // 已有子表：验证 SUB_TABLE 分支（tag 值需与写入记录一致）
            executeWithRetry(statement, "create stable " + STABLE_SUB
                    + " (ts timestamp, temperature int, humidity double) tags (device_id nchar(20))");
            executeWithRetry(statement, "create table " + SUB_TABLE + " using " + STABLE_SUB + " tags('dev-sub')");
        }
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
    @DisplayName("普通表批量写入：batchSize=2 分批提交，五种列类型与二进制列均正确落库")
    public void testWriteNormalTableInBatch() throws Exception {
        List<String> columns = Arrays.asList("ts", "c_int", "c_big", "c_double", "c_bool", "c_nchar", "c_bin");
        List<Record> records = new ArrayList<Record>();
        for (int i = 1; i <= 5; i++) {
            Record record = new DefaultRecord();
            record.addColumn(new DateColumn(new Timestamp(BASE_MILLIS + i * 1000L)));
            record.addColumn(new LongColumn(i));
            record.addColumn(new LongColumn(4000000000L + i));
            record.addColumn(new DoubleColumn(i * 10.5d));
            record.addColumn(new BoolColumn(i % 2 == 1));
            record.addColumn(new StringColumn("北京-" + i));
            record.addColumn(new BytesColumn(("bin-" + i).getBytes()));
            records.add(record);
        }

        // batchSize=2：前 4 条走两个完整批次，第 5 条走收尾批次
        writeRecords(TABLE_NORMAL, columns, 2, records);
        awaitCount(TABLE_NORMAL, 5);

        Map<Long, String[]> rows = new HashMap<Long, String[]>();
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("select ts, c_int, c_big, c_double, c_bool, c_nchar, c_bin from "
                     + TABLE_NORMAL)) {
            while (rs.next()) {
                rows.put(rs.getTimestamp("ts").getTime(), new String[]{
                        rs.getString("c_int"),
                        rs.getString("c_big"),
                        rs.getString("c_double"),
                        rs.getString("c_bool"),
                        rs.getString("c_nchar"),
                        new String(rs.getBytes("c_bin"))});
            }
        }

        assertEquals(5, rows.size(), "5 条记录应当全部落库");
        for (int i = 1; i <= 5; i++) {
            String[] row = rows.get(BASE_MILLIS + i * 1000L);
            assertEquals(String.valueOf(i), row[0], "c_int 不匹配");
            assertEquals(String.valueOf(4000000000L + i), row[1], "c_big 不匹配");
            assertEquals(i * 10.5d, Double.parseDouble(row[2]), 0.001d, "c_double 不匹配");
            assertEquals(String.valueOf(i % 2 == 1), row[3], "c_bool 不匹配");
            assertEquals("北京-" + i, row[4], "c_nchar 不匹配");
            assertEquals("bin-" + i, row[5], "c_bin 不匹配");
        }
    }

    @Test
    @DisplayName("超级表写入：column 含 tbname 时按 tbname 自动创建子表并写入 tag 值")
    public void testWriteSuperTableCreatesSubTablesByTbname() throws Exception {
        List<String> columns = Arrays.asList("tbname", "ts", "temperature", "humidity", "device_id");
        List<Record> records = new ArrayList<Record>();
        records.add(stableRecord("it_writer_stable_d1", BASE_MILLIS + 1000L, 20, 55.5d, "d1"));
        records.add(stableRecord("it_writer_stable_d1", BASE_MILLIS + 2000L, 21, 56.5d, "d1"));
        records.add(stableRecord("it_writer_stable_d2", BASE_MILLIS + 3000L, 30, 65.5d, "d2"));
        records.add(stableRecord("it_writer_stable_d2", BASE_MILLIS + 4000L, 31, 66.5d, "d2"));

        writeRecords(STABLE, columns, 2, records);
        awaitCount(STABLE, 4);

        // 超级表中应有 4 行，且 tbname/tag 与写入一致
        // 注意：只选 tag 列时 TDengine 会按 tag 去重返回，因此必须带一个普通列（temperature）才能拿到逐行结果
        Map<String, Set<String>> tagsByTable = new HashMap<String, Set<String>>();
        Map<String, Integer> countByTable = new HashMap<String, Integer>();
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("select tbname, device_id, temperature from " + STABLE)) {
            while (rs.next()) {
                String tableName = rs.getString("tbname");
                if (!tagsByTable.containsKey(tableName)) {
                    tagsByTable.put(tableName, new HashSet<String>());
                    countByTable.put(tableName, 0);
                }
                tagsByTable.get(tableName).add(rs.getString("device_id"));
                countByTable.put(tableName, countByTable.get(tableName) + 1);
            }
        }
        assertEquals(new HashSet<String>(Arrays.asList("it_writer_stable_d1", "it_writer_stable_d2")),
                tagsByTable.keySet(), "应当按 tbname 自动创建两张子表");
        assertEquals(2, countByTable.get("it_writer_stable_d1").intValue());
        assertEquals(2, countByTable.get("it_writer_stable_d2").intValue());
        assertEquals(new HashSet<String>(Arrays.asList("d1")), tagsByTable.get("it_writer_stable_d1"));
        assertEquals(new HashSet<String>(Arrays.asList("d2")), tagsByTable.get("it_writer_stable_d2"));

        // 子表本身可直接查询，验证字段值
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("select ts, temperature, humidity from it_writer_stable_d1")) {
            assertTrue(rs.next(), "子表 it_writer_stable_d1 应当有数据");
            assertEquals(BASE_MILLIS + 1000L, rs.getTimestamp("ts").getTime());
            assertEquals(20, rs.getInt("temperature"));
            assertEquals(55.5d, rs.getDouble("humidity"), 0.001d);
            assertTrue(rs.next());
            assertFalse(rs.next(), "子表 it_writer_stable_d1 只有 2 行");
        }
    }

    @Test
    @DisplayName("子表写入：tag 值与记录一致的记录通过 insert 写入已有子表")
    public void testWriteSubTableWithMatchedTags() throws Exception {
        List<String> columns = Arrays.asList("ts", "temperature", "humidity", "device_id");
        List<Record> records = new ArrayList<Record>();
        records.add(stableRecord(null, BASE_MILLIS + 5000L, 40, 70.5d, "dev-sub"));
        records.add(stableRecord(null, BASE_MILLIS + 6000L, 41, 71.5d, "dev-sub"));

        writeRecords(SUB_TABLE, columns, 1, records);
        awaitCount(SUB_TABLE, 2);

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("select ts, temperature, humidity from " + SUB_TABLE + " order by ts")) {
            assertTrue(rs.next(), "子表应当写入数据");
            assertEquals(BASE_MILLIS + 5000L, rs.getTimestamp("ts").getTime());
            assertEquals(40, rs.getInt("temperature"));
            assertEquals(70.5d, rs.getDouble("humidity"), 0.001d);
            assertTrue(rs.next());
            assertEquals(BASE_MILLIS + 6000L, rs.getTimestamp("ts").getTime());
            assertEquals(41, rs.getInt("temperature"));
            assertEquals(71.5d, rs.getDouble("humidity"), 0.001d);
            assertFalse(rs.next(), "子表应当只有 2 行数据");
        }

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("select distinct device_id from " + SUB_TABLE)) {
            assertTrue(rs.next());
            assertEquals("dev-sub", rs.getString("device_id"));
            assertFalse(rs.next());
        }
    }

    /**
     * 使用 TDengineWriter.Job 完成配置校验与切分，再由 Task 真正写入数据。
     *
     * <p>Task.startWrite 依赖 Job.init 写入的 peerPluginName，因此 Job 必须显式
     * {@code setPeerPluginName("streamreader")}，否则会对 null 调用 equals 抛 NPE。</p>
     */
    private static void writeRecords(String table, List<String> columns, int batchSize, List<Record> records) {
        Configuration jobConf = buildWriterConfiguration(table, columns, batchSize);

        TDengineWriter.Job job = new TDengineWriter.Job();
        job.setPluginJobConf(jobConf);
        job.setPeerPluginName("streamreader");
        job.init();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单个表应当只切分出一个 Task");
        Configuration slice = slices.get(0);

        TDengineWriter.Task task = new TDengineWriter.Task();
        task.setPluginJobConf(slice);
        task.setTaskPluginCollector(new NoDirtyRecordCollector());
        task.init();
        try {
            task.startWrite(new ListRecordReceiver(records));
        } finally {
            task.destroy();
            job.destroy();
        }
    }

    private static Configuration buildWriterConfiguration(String table, List<String> columns, int batchSize) {
        StringBuilder json = new StringBuilder();
        json.append("{")
                .append("\"username\":\"").append(USERNAME).append("\",")
                .append("\"password\":\"").append(PASSWORD).append("\",")
                .append("\"batchSize\":").append(batchSize).append(",")
                .append("\"column\":").append(toJsonArray(columns)).append(",")
                .append("\"connection\":[{")
                .append("\"jdbcUrl\":\"").append(jdbcUrl()).append("\",")
                .append("\"table\":[\"").append(table).append("\"]")
                .append("}]}");
        return Configuration.from(json.toString());
    }

    private static Record stableRecord(String tbname, long ts, int temperature, double humidity, String deviceId) {
        Record record = new DefaultRecord();
        if (tbname != null) {
            record.addColumn(new StringColumn(tbname));
        }
        record.addColumn(new DateColumn(new Timestamp(ts)));
        record.addColumn(new LongColumn(temperature));
        record.addColumn(new DoubleColumn(humidity));
        record.addColumn(new StringColumn(deviceId));
        return record;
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
     * 严格收集器：任何一条记录被判为脏数据都立即失败，避免"写入失败但测试通过"。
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
}