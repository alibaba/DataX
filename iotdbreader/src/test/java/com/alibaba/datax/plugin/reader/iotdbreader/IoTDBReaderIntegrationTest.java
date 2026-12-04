package com.alibaba.datax.plugin.reader.iotdbreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.util.Version;
import org.apache.iotdb.session.Session;
import org.apache.tsfile.enums.TSDataType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.text.SimpleDateFormat;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * IoTDB Reader 的 Testcontainers 集成测试：拉起真实的 IoTDB 实例，直接驱动
 * {@link IoTDBReader} 的 Job/Task 代码路径（{@code Job.init/split} + {@code Task.init/startRead}），
 * 覆盖列类型映射、{@code where} 过滤、{@code querySqls} 并行切分以及空结果集四种分支。
 *
 * <p>本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。</p>
 *
 * <p><b>关于连接方式</b>：插件走 IoTDB 原生 Java session（Thrift，端口 6667）而不是 JDBC，
 * 因此这里用 {@code GenericContainer} 暴露 6667，测试侧同样用 {@link Session} 准备数据与回查。</p>
 *
 * <p><b>关于容器内存</b>：IoTDB 镜像的 {@code conf/datanode-env.sh:22} 写死了
 * {@code MEMORY_SIZE=}，会把同名环境变量无条件清空，因此 {@code withEnv("MEMORY_SIZE", ...)}
 * 不生效，容器会按宿主机内存拉起 12GB 堆。本测试在启动命令里把该行改写为
 * {@link #CONTAINER_MEMORY} 后再拉起，避免在内存较小的运行器上因堆过大而失败。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("IoTDB Reader 真实数据库集成测试")
public class IoTDBReaderIntegrationTest {

    /**
     * 固定补丁版本：{@code apache/iotdb} 的 tag 形如 {@code 1.3.3-standalone}，
     * 它与插件依赖的 {@code iotdb-session:1.3.3} 对齐。
     */
    private static final String IMAGE = "apache/iotdb:1.3.3-standalone";
    /** IoTDB 原生 session 的 Thrift 端口（非 JDBC） */
    private static final int THRIFT_PORT = 6667;
    /**
     * 容器堆大小。镜像 {@code conf/datanode-env.sh:22} 写死了 {@code MEMORY_SIZE=}，
     * 会把同名环境变量无条件清空，仅靠 {@code withEnv} 不生效；启动前需要改写该行。
     */
    private static final String CONTAINER_MEMORY = "512M";

    private static final String DATABASE = "root.it_reader";
    private static final String USERNAME = "root";
    private static final String PASSWORD = "root";

    /** 全类型设备：覆盖 reader 里每一个 TSDataType 分支（DATE 除外，DATE 列单列一个设备） */
    private static final String DEVICE_TYPES = DATABASE + ".types";
    private static final String DEVICE_DATE = DATABASE + ".date_dev";
    private static final String DEVICE_WINDOW = DATABASE + ".window";

    private static final List<String> MEASUREMENTS_TYPES = Arrays.asList(
            "c_bool", "c_int", "c_long", "c_float", "c_double", "c_str");

    /** 时间窗用例的基准时刻：2024-03-01T00:00:00Z */
    private static final long BASE_MILLIS = 1709251200000L;

    @Container
    private static final GenericContainer<?> IOTDB =
            new GenericContainer<>(DockerImageName.parse(IMAGE))
                    .withExposedPorts(THRIFT_PORT)
                    // 镜像的 conf/datanode-env.sh 里有一行写死的 MEMORY_SIZE=，会把同名环境变量清空，
                    // 导致容器按宿主机内存拉起 12GB 堆。这里把它改写成固定值再启动。
                    .withCommand("bash", "-c",
                            "sed -i 's/^MEMORY_SIZE=$/MEMORY_SIZE=" + CONTAINER_MEMORY + "/' /iotdb/conf/datanode-env.sh"
                                    + " && exec /iotdb/sbin/entrypoint.sh all")
                    .waitingFor(Wait.forLogMessage(".*Congratulations, IoTDB DataNode is set up successfully.*", 1)
                            .withStartupTimeout(Duration.ofMinutes(3)));

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        Session session = openSession();
        try {
            session.executeNonQueryStatement("create database " + DATABASE);

            // 全类型设备：BOOLEAN/INT32/INT64/FLOAT/DOUBLE/TEXT 各一列，3 行数据
            List<String> measurements = MEASUREMENTS_TYPES;
            List<TSDataType> types = Arrays.asList(
                    TSDataType.BOOLEAN, TSDataType.INT32, TSDataType.INT64,
                    TSDataType.FLOAT, TSDataType.DOUBLE, TSDataType.TEXT);
            List<Long> timestamps = new ArrayList<Long>();
            List<List<String>> measurementsList = new ArrayList<List<String>>();
            List<List<TSDataType>> typesList = new ArrayList<List<TSDataType>>();
            List<List<Object>> valuesList = new ArrayList<List<Object>>();
            for (int i = 1; i <= 3; i++) {
                timestamps.add(BASE_MILLIS + i * 1000L);
                measurementsList.add(measurements);
                typesList.add(types);
                valuesList.add(Arrays.<Object>asList(
                        i % 2 == 1,
                        i,
                        4000000000L + i,
                        1.5f * i,
                        2.25d * i,
                        "文本-" + i));
            }
            session.insertRecordsOfOneDevice(DEVICE_TYPES, timestamps, measurementsList, typesList, valuesList);

            // DATE 设备：验证 reader 的 DATE 分支（Date.valueOf(LocalDate)）
            session.insertRecordsOfOneDevice(
                    DEVICE_DATE,
                    Collections.singletonList(BASE_MILLIS + 10_000L),
                    Collections.singletonList(Collections.singletonList("c_date")),
                    Collections.singletonList(Collections.<TSDataType>singletonList(TSDataType.DATE)),
                    Collections.singletonList(Collections.<Object>singletonList(
                            java.time.LocalDate.of(2024, 3, 1))));

            // 时间窗设备：每秒一条，c_int = 秒序号，用于验证 where 过滤
            for (int second = 1; second <= 5; second++) {
                session.insertRecord(
                        DEVICE_WINDOW,
                        BASE_MILLIS + second * 1000L,
                        Collections.singletonList("c_int"),
                        Collections.<TSDataType>singletonList(TSDataType.INT32),
                        (Object) second);
            }
        } finally {
            session.close();
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!IOTDB.isRunning()) {
            return;
        }
        Session session = openSession();
        try {
            session.executeNonQueryStatement("delete database " + DATABASE);
        } finally {
            session.close();
        }
    }

    @Test
    @DisplayName("device+measurements 分支：全类型列的 TSDataType 映射正确，时间列落在 timeColumnPosition")
    public void testReadAllColumnTypes() throws Exception {
        Map<String, Object> parameters = baseParameters();
        parameters.put("device", DEVICE_TYPES);
        parameters.put("measurements", MEASUREMENTS_TYPES);

        List<Record> records = readAll(parameters);

        assertEquals(3, records.size(), "3 条记录应当全部读出");
        // 目标列顺序 = [时间列] + measurements，因为 timeColumnPosition 默认 0
        int timePos = 0;
        Map<Long, Record> byTime = new HashMap<Long, Record>();
        for (Record record : records) {
            assertEquals(MEASUREMENTS_TYPES.size() + 1, record.getColumnNumber(),
                    "Record 列数应为 1 个时间列 + " + MEASUREMENTS_TYPES.size() + " 个测点");
            byTime.put(record.getColumn(timePos).asLong(), record);
        }

        for (int i = 1; i <= 3; i++) {
            long ts = BASE_MILLIS + i * 1000L;
            Record record = byTime.get(ts);
            assertNotNull(record, "缺少时间戳为 " + ts + " 的记录");

            Column cBool = record.getColumn(1);
            Column cInt = record.getColumn(2);
            Column cLong = record.getColumn(3);
            Column cFloat = record.getColumn(4);
            Column cDouble = record.getColumn(5);
            Column cStr = record.getColumn(6);

            assertEquals(Column.Type.BOOL, cBool.getType(), "BOOLEAN 应映射为 BoolColumn");
            assertEquals(i % 2 == 1, cBool.asBoolean().booleanValue(), "c_bool 不匹配");

            assertEquals(Column.Type.LONG, cInt.getType(), "INT32 应映射为 LongColumn");
            assertEquals((long) i, cInt.asLong().longValue(), "c_int 不匹配");

            assertEquals(Column.Type.LONG, cLong.getType(), "INT64 应映射为 LongColumn");
            assertEquals(4000000000L + i, cLong.asLong().longValue(), "c_long 不匹配");

            assertEquals(Column.Type.DOUBLE, cFloat.getType(), "FLOAT 应映射为 DoubleColumn");
            assertEquals(1.5d * i, cFloat.asDouble(), 0.0001d, "c_float 不匹配");

            assertEquals(Column.Type.DOUBLE, cDouble.getType(), "DOUBLE 应映射为 DoubleColumn");
            assertEquals(2.25d * i, cDouble.asDouble(), 0.0001d, "c_double 不匹配");

            assertEquals(Column.Type.STRING, cStr.getType(), "TEXT 应映射为 StringColumn");
            assertEquals("文本-" + i, cStr.asString(), "c_str 不匹配");
        }
    }

    @Test
    @DisplayName("DATE 列：reader 按 Date.valueOf(LocalDate) 转成 DateColumn")
    public void testReadDateColumn() throws Exception {
        Map<String, Object> parameters = baseParameters();
        parameters.put("device", DEVICE_DATE);
        parameters.put("measurements", Collections.singletonList("c_date"));

        List<Record> records = readAll(parameters);

        assertEquals(1, records.size(), "DATE 设备只有 1 条记录");
        Column cDate = records.get(0).getColumn(1);
        assertEquals(Column.Type.DATE, cDate.getType(), "DATE 应映射为 DateColumn");
        // reader 用 java.sql.Date.valueOf(LocalDate) 折算，得到的是**当前时区**下该日的 00:00，
        // 因此不能断言固定 epoch，只能断言“日历日”本身。
        SimpleDateFormat format = new SimpleDateFormat("yyyy-MM-dd");
        assertEquals("2024-03-01", format.format(new Date(cDate.asLong())),
                "DATE 应当落在 2024-03-01（当前时区 " + TimeZone.getDefault().getID() + "）");
    }

    @Test
    @DisplayName("where 分支：拼接出的 SQL 生效，只返回时间窗内的记录")
    public void testReadWithWhere() throws Exception {
        Map<String, Object> parameters = baseParameters();
        parameters.put("device", DEVICE_WINDOW);
        parameters.put("measurements", Collections.singletonList("c_int"));
        // 秒序号 1..5，只取时间窗 [BASE+2000, BASE+4000]
        parameters.put("where", "time >= " + (BASE_MILLIS + 2000L) + " and time <= " + (BASE_MILLIS + 4000L));

        List<Record> records = readAll(parameters);

        assertEquals(3, records.size(), "where 应当过滤掉时间窗外的 2 条记录");
        List<Long> values = new ArrayList<Long>();
        for (Record record : records) {
            values.add(record.getColumn(1).asLong());
        }
        Collections.sort(values);
        assertEquals(Arrays.asList(2L, 3L, 4L), values, "c_int 应为 2,3,4");
    }

    @Test
    @DisplayName("querySqls 分支：每个 SQL 切成一个 Task，结果并集不重不漏")
    public void testSplitByQuerySqls() throws Exception {
        Map<String, Object> parameters = baseParameters();
        parameters.put("querySqls", Arrays.asList(
                "select c_int from " + DEVICE_WINDOW + " where time <= " + (BASE_MILLIS + 2000L),
                "select c_int from " + DEVICE_WINDOW + " where time > " + (BASE_MILLIS + 2000L)));

        IoTDBReader.Job job = new IoTDBReader.Job();
        job.setPluginJobConf(Configuration.from(parameters));
        job.setPeerPluginName("txtfilewriter");
        job.init();
        List<Configuration> slices = job.split(1);

        assertEquals(2, slices.size(), "两个 querySqls 应当切成 2 个 Task");
        List<Long> values = new ArrayList<Long>();
        for (Configuration slice : slices) {
            for (Record record : readSlice(slice)) {
                values.add(record.getColumn(1).asLong());
            }
        }
        Collections.sort(values);
        assertEquals(Arrays.asList(1L, 2L, 3L, 4L, 5L), values, "两个 SQL 的结果并集应覆盖 1..5 且不重复");
    }

    @Test
    @DisplayName("device 不含测点时：只返回 Time 列，不产生任何记录")
    public void testReadEmptyDevice() throws Exception {
        Map<String, Object> parameters = baseParameters();
        parameters.put("device", DATABASE + ".not_exist");
        parameters.put("measurements", Collections.singletonList("c_int"));

        List<Record> records = readAll(parameters);

        assertTrue(records.isEmpty(), "不存在的设备应当返回空结果集，而不是报错");
    }

    /**
     * Job.init/split 之后驱动单个 Task 读完所有记录。
     */
    private static List<Record> readAll(Map<String, Object> parameters) {
        IoTDBReader.Job job = new IoTDBReader.Job();
        job.setPluginJobConf(Configuration.from(parameters));
        job.setPeerPluginName("txtfilewriter");
        job.init();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "不带 querySqls 时应当只切分出一个 Task");

        return readSlice(slices.get(0));
    }

    private static List<Record> readSlice(Configuration slice) {
        IoTDBReader.Task task = new IoTDBReader.Task();
        task.setPluginJobConf(slice);
        task.setTaskPluginCollector(new NoDirtyRecordCollector());
        task.init();
        ListRecordSender sender = new ListRecordSender();
        try {
            task.startRead(sender);
        } finally {
            task.destroy();
        }
        return sender.getRecords();
    }

    private static Map<String, Object> baseParameters() {
        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.USERNAME, USERNAME);
        parameters.put(Key.PASSWORD, PASSWORD);
        parameters.put(Key.HOST, IOTDB.getHost());
        parameters.put(Key.PORT, IOTDB.getMappedPort(THRIFT_PORT));
        parameters.put(Key.FETCH_SIZE, 10000);
        parameters.put(Key.VERSION, Version.V_1_0.name());
        parameters.put(Key.TIME_COLUMN_POSITION, 0);
        parameters.put(Key.QUERY_SQLS, Collections.emptyList());
        return parameters;
    }

    private static Session openSession() throws Exception {
        Session session = new Session.Builder()
                .host(IOTDB.getHost())
                .port(IOTDB.getMappedPort(THRIFT_PORT))
                .username(USERNAME)
                .password(PASSWORD)
                .version(Version.V_1_0)
                .build();
        session.open(false);
        return session;
    }

    /**
     * 严格收集器：任何一条记录被判为脏数据都立即失败，避免"读失败但测试通过"。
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
     * 把 Reader 发出的 Record 收进内存列表，便于断言。
     */
    private static final class ListRecordSender implements RecordSender {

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
        }

        @Override
        public void terminate() {
        }

        @Override
        public void shutdown() {
        }

        private List<Record> getRecords() {
            return records;
        }
    }

    /**
     * 仅用于让编译器与静态检查感知 SessionDataSet 的存在：reader 对空结果集的处理依赖
     * {@code SessionDataSet#hasNext()} 直接返回 false，而不是抛异常。
     */
    @SuppressWarnings("unused")
    private static void referenceSessionDataSet(SessionDataSet dataSet) throws Exception {
        dataSet.close();
    }
}