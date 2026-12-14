package com.alibaba.datax.plugin.writer.iotdbwriter;

import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.BytesColumn;
import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.util.Configuration;
import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.util.Version;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.session.TableSessionBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.Field;
import org.apache.tsfile.read.common.RowRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * IoTDB Writer 的 Testcontainers 集成测试：拉起真实的 IoTDB 实例，直接驱动
 * {@link IoTDBWriter} 的 Job/Task 代码路径（{@code Job.init/split} + {@code Task.init/startWrite}），
 * 覆盖列类型下发、{@code batchSize} 分批提交、NULL 列、DATE 列以及 {@code preSql} 五条真实分支。
 *
 * <p>本测试由 Maven 默认测试发现规则执行；没有 Docker 时自动跳过（与仓库其它插件一致）。</p>
 *
 * <p><b>关于 DATE 列</b>：IoTDB 的 session 层在 {@code TSDataType.DATE} 上只接受
 * {@link java.time.LocalDate}，直接下发 {@link java.util.Date} 会抛
 * {@code ClassCastException: java.util.Date cannot be cast to java.time.LocalDate}。
 * Writer 在 {@code case DATE} 里做了 epoch-millis → {@code LocalDate} 的折算，本类即验证该行为。</p>
 *
 * <p><b>关于容器内存</b>：IoTDB 镜像的 {@code conf/datanode-env.sh:22} 写死了
 * {@code MEMORY_SIZE=}，会把同名环境变量无条件清空，因此 {@code withEnv("MEMORY_SIZE", ...)}
 * 不生效，容器会按宿主机内存拉起 12GB 堆。本测试在启动命令里把该行改写为
 * {@link #CONTAINER_MEMORY} 后再拉起，避免在内存较小的运行器上因堆过大而失败。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("IoTDB Writer 真实数据库集成测试")
public class IoTDBWriterIntegrationTest {

    /** 固定补丁版本，与插件依赖的 {@code iotdb-session:2.0.10} 对齐 */
    private static final String IMAGE = "apache/iotdb:2.0.10-standalone";
    /** IoTDB 原生 session 的 Thrift 端口（非 JDBC） */
    private static final int THRIFT_PORT = 6667;
    /**
     * 容器堆大小。镜像 {@code conf/datanode-env.sh:22} 写死了 {@code MEMORY_SIZE=}，
     * 会把同名环境变量无条件清空，仅靠 {@code withEnv} 不生效；启动前需要改写该行。
     */
    private static final String CONTAINER_MEMORY = "768M";

    private static final String DATABASE = "root.it_writer";
    private static final String TABLE_DATABASE = "it_writer_table";
    private static final String TABLE_NAME = "readings";
    private static boolean tableDatabaseReady;
    private static final String USERNAME = "root";
    private static final String PASSWORD = "root";

    private static final String DEVICE_TYPES = DATABASE + ".types";
    private static final String DEVICE_TYPED_COLUMN = DATABASE + ".typed_column";
    private static final String DEVICE_BATCH = DATABASE + ".batch";
    private static final String DEVICE_NULL = DATABASE + ".null_dev";
    private static final String DEVICE_DATE = DATABASE + ".date_dev";
    private static final String DEVICE_DATE_COLUMN = DATABASE + ".date_column";
    private static final String DEVICE_PRESQL = DATABASE + ".presql";
    private static final String DEVICE_PRESQL_MULTI = DATABASE + ".presql_multi";
    private static final String DEVICE_DIRTY = DATABASE + ".dirty";
    private static final String DEVICE_DIRTY2 = DATABASE + ".dirty2";

    private static final long BASE_MILLIS = 1709251200000L;

    private static String containerStartupCommand() {
        return "set -e; "
                + "set_property() { key=\"$1\"; value=\"$2\"; file=\"$3\"; "
                + "sed -i \"/^${key}=/d\" \"$file\"; printf '%s=%s\\n' \"$key\" \"$value\" >> \"$file\"; "
                + "grep -q \"^${key}=${value}$\" \"$file\" || { echo \"failed to set ${key}\" >&2; exit 1; }; }; "
                + "set_property MEMORY_SIZE " + CONTAINER_MEMORY + " /iotdb/conf/datanode-env.sh; "
                + "set_property dn_rpc_address 0.0.0.0 /iotdb/conf/iotdb-system.properties; "
                + "set_property data_region_per_data_node 20 /iotdb/conf/iotdb-system.properties; "
                + "set_property data_region_group_extension_policy CUSTOM /iotdb/conf/iotdb-system.properties; "
                + "set_property default_data_region_group_num_per_database 2 /iotdb/conf/iotdb-system.properties; "
                + "exec /iotdb/sbin/entrypoint.sh all";
    }

    @Container
    private static final GenericContainer<?> IOTDB =
            new GenericContainer<>(DockerImageName.parse(IMAGE))
                    .withExposedPorts(THRIFT_PORT)
                    // 镜像的 conf/datanode-env.sh 里有一行写死的 MEMORY_SIZE=，会把同名环境变量清空，
                    // 导致容器按宿主机内存拉起 12GB 堆。这里把它改写成固定值再启动。
                    .withCommand("bash", "-c", containerStartupCommand())
                    .waitingFor(new WaitAllStrategy()
                            .withStrategy(Wait.forLogMessage(
                                    ".*Congratulations, IoTDB DataNode is set up successfully.*", 1))
                            .withStrategy(Wait.forListeningPort())
                            .withStartupTimeout(Duration.ofMinutes(3)));

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        Session session = openSession();
        try {
            session.executeNonQueryStatement("create database " + DATABASE);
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
        if (tableDatabaseReady) {
            ITableSession tableSession = openTableSession(null);
            try {
                tableSession.executeNonQueryStatement("DROP DATABASE " + TABLE_DATABASE);
            } finally {
                tableSession.close();
            }
        }
    }

    @Test
    @DisplayName("全类型写入：BOOL/INT64/DOUBLE/STRING 四种 Column 各自落到对应 TSDataType")
    public void testWriteAllColumnTypes() throws Exception {
        List<String> measurements = Arrays.asList("c_bool", "c_long", "c_double", "c_str");
        List<Record> records = new ArrayList<Record>();
        for (int i = 1; i <= 3; i++) {
            Record record = TestRecords.record();
            record.addColumn(new DateColumn(BASE_MILLIS + i * 1000L));   // 时间列，位置 0
            record.addColumn(new BoolColumn(i % 2 == 1));
            record.addColumn(new LongColumn(4000000000L + i));
            record.addColumn(new DoubleColumn(2.25d * i));
            record.addColumn(new StringColumn("文本-" + i));
            records.add(record);
        }

        writeRecords(DEVICE_TYPES, measurements, 2, records, null);
        assertEquals(3, countRecords(DEVICE_TYPES), "3 条记录应当全部落库");

        Session session = openSession();
        try {
            SessionDataSet dataSet = session.executeQueryStatement(
                    "select c_bool,c_long,c_double,c_str from " + DEVICE_TYPES);
            Map<Long, String[]> rows = new HashMap<Long, String[]>();
            while (dataSet.hasNext()) {
                RowRecord row = dataSet.next();
                List<Field> fields = row.getFields();
                rows.put(row.getTimestamp(), new String[]{
                        String.valueOf(fields.get(0).getBoolV()),
                        String.valueOf(fields.get(1).getLongV()),
                        String.valueOf(fields.get(2).getDoubleV()),
                        fields.get(3).getStringValue()});
            }
            dataSet.close();

            assertEquals(3, rows.size(), "回查应当读到 3 行");
            for (int i = 1; i <= 3; i++) {
                String[] row = rows.get(BASE_MILLIS + i * 1000L);
                assertNotNull(row, "缺少时间戳为 " + (BASE_MILLIS + i * 1000L) + " 的行");
                assertEquals(String.valueOf(i % 2 == 1), row[0], "c_bool 不匹配");
                assertEquals(String.valueOf(4000000000L + i), row[1], "c_long 不匹配");
                assertEquals(2.25d * i, Double.parseDouble(row[2]), 0.0001d, "c_double 不匹配");
                assertEquals("文本-" + i, row[3], "c_str 不匹配");
            }
        } finally {
            session.close();
        }
    }

    @Test
    @DisplayName("Table 模型：按 column schema 构造 Tablet，支持批量写入和非首位时间列")
    public void testWriteTableModelWithColumnSchema() throws Exception {
        setUpTableDatabase();
        List<Record> records = new ArrayList<Record>();
        for (int i = 1; i <= 2; i++) {
            Record record = TestRecords.record();
            record.addColumn(new StringColumn("north"));
            record.addColumn(new DateColumn(BASE_MILLIS + i * 1000L));
            record.addColumn(new StringColumn("station-1"));
            record.addColumn(new StringColumn("sensor-main"));
            record.addColumn(new DoubleColumn(i * 2.5d));
            record.setMeta(Collections.singletonMap(IoTDBWriterRecordSchema.COLUMN_NAMES_META_KEY,
                    IoTDBWriterRecordSchema.encode(
                            Arrays.asList("site", "time", "location", "sensor", "reading"))));
            records.add(record);
        }

        writeTableRecords(records, 1);

        ITableSession session = openTableSession(TABLE_DATABASE);
        try {
            SessionDataSet dataSet = session.executeQueryStatement(
                    "SELECT time, site, location, sensor, reading FROM " + TABLE_NAME);
            List<String> columnNames = dataSet.getColumnNames();
            int timeColumnIndex = columnIndex(columnNames, "time");
            int siteColumnIndex = columnIndex(columnNames, "site");
            int locationColumnIndex = columnIndex(columnNames, "location");
            int sensorColumnIndex = columnIndex(columnNames, "sensor");
            int readingColumnIndex = columnIndex(columnNames, "reading");
            List<Long> timestamps = new ArrayList<Long>();
            List<Double> readings = new ArrayList<Double>();
            List<String> sensors = new ArrayList<String>();
            List<String> locations = new ArrayList<String>();
            while (dataSet.hasNext()) {
                RowRecord row = dataSet.next();
                List<Field> fields = row.getFields();
                if (fields.size() == columnNames.size()) {
                    timestamps.add(fields.get(timeColumnIndex).getLongV());
                    assertEquals("north", fields.get(siteColumnIndex).getStringValue());
                    locations.add(fields.get(locationColumnIndex).getStringValue());
                    sensors.add(fields.get(sensorColumnIndex).getStringValue());
                    readings.add(fields.get(readingColumnIndex).getDoubleV());
                } else {
                    int siteFieldIndex = siteColumnIndex;
                    int locationFieldIndex = locationColumnIndex;
                    int sensorFieldIndex = sensorColumnIndex;
                    int readingFieldIndex = readingColumnIndex;
                    if (timeColumnIndex >= 0 && timeColumnIndex < siteFieldIndex) {
                        siteFieldIndex--;
                    }
                    if (timeColumnIndex >= 0 && timeColumnIndex < sensorFieldIndex) {
                        sensorFieldIndex--;
                    }
                    if (timeColumnIndex >= 0 && timeColumnIndex < locationFieldIndex) {
                        locationFieldIndex--;
                    }
                    if (timeColumnIndex >= 0 && timeColumnIndex < readingFieldIndex) {
                        readingFieldIndex--;
                    }
                    timestamps.add(row.getTimestamp());
                    assertEquals("north", fields.get(siteFieldIndex).getStringValue());
                    locations.add(fields.get(locationFieldIndex).getStringValue());
                    sensors.add(fields.get(sensorFieldIndex).getStringValue());
                    readings.add(fields.get(readingFieldIndex).getDoubleV());
                }
            }
            dataSet.close();

            assertEquals(2, timestamps.size(), "两条 Table 记录都应当写入");
            Collections.sort(timestamps);
            assertEquals(Arrays.asList(BASE_MILLIS + 1000L, BASE_MILLIS + 2000L), timestamps,
                    "Table 行时间戳应当各自保留");
            Collections.sort(readings);
            assertEquals(Arrays.asList(2.5d, 5.0d), readings,
                    "Table field 列应当保留两条输入记录的值");
            Collections.sort(sensors);
            assertEquals(Arrays.asList("sensor-main", "sensor-main"), sensors,
                    "同一 TAG 组合的 ATTRIBUTE 值应一致");
            Collections.sort(locations);
            assertEquals(Arrays.asList("station-1", "station-1"), locations,
                    "多个 TAG 列应当组成稳定的设备标识");
        } finally {
            session.close();
        }
    }

    @Test
    @DisplayName("Tree column：按列定义类型写入，并支持非首位时间列")
    public void testWriteTreeModelWithColumnSchema() throws Exception {
        List<Map<String, Object>> columns = new ArrayList<Map<String, Object>>();
        columns.add(tableColumn("count", "INT32", null));
        columns.add(tableColumn("time", "TIMESTAMP", null));
        columns.add(tableColumn("reading", "DOUBLE", null));

        Record record = TestRecords.record();
        record.addColumn(new LongColumn(9L));
        record.addColumn(new DateColumn(BASE_MILLIS + 5000L));
        record.addColumn(new DoubleColumn(2.5d));
        record.setMeta(Collections.singletonMap(IoTDBWriterRecordSchema.COLUMN_NAMES_META_KEY,
                IoTDBWriterRecordSchema.encode(Arrays.asList("count", "time", "reading"))));

        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.USERNAME, USERNAME);
        parameters.put(Key.PASSWORD, PASSWORD);
        parameters.put(Key.HOST, IOTDB.getHost());
        parameters.put(Key.PORT, IOTDB.getMappedPort(THRIFT_PORT));
        parameters.put(Key.MODEL, "tree");
        parameters.put(Key.VERSION, Version.V_1_0.name());
        parameters.put(Key.DEVICE, DEVICE_TYPED_COLUMN);
        parameters.put(Key.COLUMN, columns);
        parameters.put(Key.TIME_COLUMN_POSITION, 0);
        parameters.put(Key.BATCH_SIZE, 10);
        writeRecordsWithConfiguration(Configuration.from(parameters),
                Collections.singletonList(record));

        Session session = openSession();
        try {
            SessionDataSet dataSet = session.executeQueryStatement(
                    "SELECT count, reading FROM " + DEVICE_TYPED_COLUMN);
            assertTrue(dataSet.hasNext(), "Tree column 配置应写入一行");
            RowRecord row = dataSet.next();
            assertEquals(BASE_MILLIS + 5000L, row.getTimestamp());
            assertEquals(9, row.getFields().get(0).getIntV());
            assertEquals(2.5d, row.getFields().get(1).getDoubleV(), 0.0001d);
            assertFalse(dataSet.hasNext());
            dataSet.close();
        } finally {
            session.close();
        }
    }

    @Test
    @DisplayName("batchSize 分批提交：batchSize=2 时 5 条记录分 3 批写入，数据完整")
    public void testWriteInBatches() throws Exception {
        List<String> measurements = Collections.singletonList("c_int");
        List<Record> records = new ArrayList<Record>();
        for (int i = 1; i <= 5; i++) {
            Record record = TestRecords.record();
            record.addColumn(new DateColumn(BASE_MILLIS + i * 1000L));
            record.addColumn(new LongColumn(i));
            records.add(record);
        }

        // batchSize=2：前 4 条走两个完整批次，第 5 条走收尾批次
        writeRecords(DEVICE_BATCH, measurements, 2, records, null);
        assertEquals(5, countRecords(DEVICE_BATCH), "分批写入后 5 条记录应当全部落库");
    }

    @Test
    @DisplayName("NULL 列：Column.Type.NULL 下发 null 类型与 null 值，不被计为脏数据")
    public void testWriteNullColumn() throws Exception {
        List<String> measurements = Arrays.asList("c_int", "c_str");
        Record record = TestRecords.record();
        record.addColumn(new DateColumn(BASE_MILLIS + 1000L));
        record.addColumn(new LongColumn(7L));
        record.addColumn(new StringColumn());   // 无参构造 → rawData=null，type=STRING

        Record nullTyped = TestRecords.record();
        nullTyped.addColumn(new DateColumn(BASE_MILLIS + 2000L));
        nullTyped.addColumn(new LongColumn(8L));
        nullTyped.addColumn(NullColumnHolder.NULL_COLUMN);

        writeRecords(DEVICE_NULL, measurements, 10, Arrays.asList(record, nullTyped), null);

        assertEquals(2, countRecords(DEVICE_NULL), "含 null 值的 2 条记录都应当落库");
    }

    @Test
    @DisplayName("DATE 列：DataX 的 DATE（epoch millis）折算成 IoTDB 的 DATE(LocalDate) 并正确回查")
    public void testWriteDateColumn() throws Exception {
        List<String> measurements = Collections.singletonList("c_date");
        Record record = TestRecords.record();
        record.addColumn(new DateColumn(BASE_MILLIS + 1000L));
        // 2024-03-01T00:00:00Z
        record.addColumn(new DateColumn(BASE_MILLIS));

        writeRecords(DEVICE_DATE, measurements, 10, Collections.singletonList(record), null);
        assertDateWritten(DEVICE_DATE);
    }

    @Test
    @DisplayName("Tree column 声明 DATE：与类型推导路径折算结果一致")
    public void testWriteTreeDateColumnWithDeclaredType() throws Exception {
        List<Map<String, Object>> columns = new ArrayList<Map<String, Object>>();
        columns.add(tableColumn("c_date", "DATE", null));

        Record record = TestRecords.record();
        record.addColumn(new DateColumn(BASE_MILLIS + 1000L));
        record.addColumn(new DateColumn(BASE_MILLIS));

        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.USERNAME, USERNAME);
        parameters.put(Key.PASSWORD, PASSWORD);
        parameters.put(Key.HOST, IOTDB.getHost());
        parameters.put(Key.PORT, IOTDB.getMappedPort(THRIFT_PORT));
        parameters.put(Key.MODEL, "tree");
        parameters.put(Key.VERSION, Version.V_1_0.name());
        parameters.put(Key.DEVICE, DEVICE_DATE_COLUMN);
        parameters.put(Key.COLUMN, columns);
        parameters.put(Key.TIME_COLUMN_POSITION, 0);
        writeRecordsWithConfiguration(Configuration.from(parameters), Collections.singletonList(record));

        assertDateWritten(DEVICE_DATE_COLUMN);
    }

    private static void assertDateWritten(String device) throws Exception {
        assertEquals(1, countRecords(device), "DATE 记录应当落库");
        Session session = openSession();
        try {
            SessionDataSet dataSet = session.executeQueryStatement("select c_date from " + device);
            assertTrue(dataSet.hasNext(), "DATE 设备应当有数据");
            Field field = dataSet.next().getFields().get(0);
            assertEquals(TSDataType.DATE, field.getDataType(), "写入的列类型应为 DATE");
            assertEquals(LocalDate.of(2024, 3, 1), field.getDateV(), "DATE 值不匹配");
            dataSet.close();
        } finally {
            session.close();
        }
    }

    @Test
    @DisplayName("preSql 只在 Job 阶段执行一次：3 个写 Task 并发时不会互相删掉已写入的数据")
    public void testPreSqlRunsOnceForAllTasks() throws Exception {
        List<String> measurements = Collections.singletonList("c_int");

        // 每个 Task 各写一个点；preSql 若按 Task 执行，后执行的 delete 会把先写入的点删掉。
        List<Record> records = new ArrayList<Record>();
        for (int i = 1; i <= 3; i++) {
            Record record = TestRecords.record();
            record.addColumn(new DateColumn(BASE_MILLIS + i * 1000L));
            record.addColumn(new LongColumn((long) i));
            records.add(record);
        }

        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.USERNAME, USERNAME);
        parameters.put(Key.PASSWORD, PASSWORD);
        parameters.put(Key.HOST, IOTDB.getHost());
        parameters.put(Key.PORT, IOTDB.getMappedPort(THRIFT_PORT));
        parameters.put(Key.VERSION, Version.V_1_0.name());
        parameters.put(Key.TIME_COLUMN_POSITION, 0);
        parameters.put(Key.DEVICE, DEVICE_PRESQL_MULTI);
        parameters.put(Key.MEASUREMENTS, measurements);
        parameters.put(Key.BATCH_SIZE, 10);
        parameters.put(Key.PRE_SQL, Collections.singletonList(
                "delete from " + DEVICE_PRESQL_MULTI + ".*"));

        IoTDBWriter.Job job = new IoTDBWriter.Job();
        job.setPluginJobConf(Configuration.from(parameters));
        job.setPeerPluginName("streamreader");
        job.init();
        job.prepare();
        List<Configuration> slices = job.split(3);
        assertEquals(3, slices.size());
        try {
            for (int i = 0; i < slices.size(); i++) {
                IoTDBWriter.Task task = new IoTDBWriter.Task();
                task.setPluginJobConf(slices.get(i));
                task.setTaskPluginCollector(TestCollectors.noDirty());
                task.init();
                try {
                    task.prepare();
                    task.startWrite(TestRecords.receiver(Collections.singletonList(records.get(i))));
                } finally {
                    task.destroy();
                }
            }
        } finally {
            job.destroy();
        }

        assertEquals(3, countRecords(DEVICE_PRESQL_MULTI),
                "preSql 若随 Task 重复执行，先写入的点会被后执行的 delete 删掉");
    }

    @Test
    @DisplayName("preSql：重复写入前清空旧数据")
    public void testPreSql() throws Exception {
        List<String> measurements = Collections.singletonList("c_int");

        Record first = TestRecords.record();
        first.addColumn(new DateColumn(BASE_MILLIS + 1000L));
        first.addColumn(new LongColumn(1L));
        writeRecords(DEVICE_PRESQL, measurements, 10, Collections.singletonList(first), null);
        assertEquals(1, countRecords(DEVICE_PRESQL), "第一次写入应当落库 1 条");

        // 第二次写入：preSql 先删掉 1 秒之前的点，新点落在 2 秒。
        // 注意 IoTDB 的 delete 必须带层级通配符：`delete from root.it_writer.presql`
        // 会**静默不生效**（不报错也不删），必须写成 `delete from root.it_writer.presql.*`。
        Record second = TestRecords.record();
        second.addColumn(new DateColumn(BASE_MILLIS + 2000L));
        second.addColumn(new LongColumn(2L));
        writeRecords(DEVICE_PRESQL, measurements, 10, Collections.singletonList(second),
                Collections.singletonList("delete from " + DEVICE_PRESQL + ".* where time <= " + (BASE_MILLIS + 1000L)));

        assertEquals(1, countRecords(DEVICE_PRESQL), "preSql 应当删掉旧数据，只剩新的 1 条");
        Session session = openSession();
        try {
            SessionDataSet dataSet = session.executeQueryStatement("select c_int from " + DEVICE_PRESQL);
            assertTrue(dataSet.hasNext());
            RowRecord row = dataSet.next();
            assertEquals(BASE_MILLIS + 2000L, row.getTimestamp(), "只应剩下第二次写入的点");
            // 写入侧是 LongColumn，映射到 IoTDB 的 INT64，回查时应用 getLongV() 而不是 getIntV()
            assertEquals(2L, row.getFields().get(0).getLongV(), "c_int 应为 2");
            assertFalse(dataSet.hasNext(), "不应有多余记录");
            dataSet.close();
        } finally {
            session.close();
        }
    }

    @Test
    @DisplayName("脏数据隔离：measurements 与列数不匹配的记录计为脏数据，同批其它记录仍正常写入")
    public void testDirtyRecordDoesNotBreakBatch() throws Exception {
        List<String> measurements = Arrays.asList("c_a", "c_b");

        // 第 1 条正常：时间 + 2 个测点
        Record good1 = TestRecords.record();
        good1.addColumn(new DateColumn(BASE_MILLIS + 1000L));
        good1.addColumn(new LongColumn(1L));
        good1.addColumn(new LongColumn(2L));

        // 第 2 条脏数据：只有 1 个测点，与 measurements 的 2 个不匹配
        Record bad = TestRecords.record();
        bad.addColumn(new DateColumn(BASE_MILLIS + 2000L));
        bad.addColumn(new LongColumn(3L));

        // 第 3 条正常
        Record good2 = TestRecords.record();
        good2.addColumn(new DateColumn(BASE_MILLIS + 3000L));
        good2.addColumn(new LongColumn(4L));
        good2.addColumn(new LongColumn(5L));

        // 宽容收集器：脏数据不报错；batchSize=10 表示三条同一批
        writeRecords(DEVICE_DIRTY, measurements, 10, Arrays.asList(good1, bad, good2), null, true);

        assertEquals(2, countRecords(DEVICE_DIRTY),
                "脏数据应当被剔除，两条合法记录仍应写入（修复前整批会抛 ArrayIndexOutOfBoundsException）");
    }

    @Test
    @DisplayName("脏数据隔离：不支持的列类型计为脏数据，不影响同批其它记录")
    public void testUnsupportedColumnTypeIsIsolated() throws Exception {
        List<String> measurements = Collections.singletonList("c_str");

        Record good = TestRecords.record();
        good.addColumn(new DateColumn(BASE_MILLIS + 1000L));
        good.addColumn(new StringColumn("ok"));

        // BYTES 类型在 writer 的 switch 里没有分支，会走 default 抛 RuntimeException
        Record bad = TestRecords.record();
        bad.addColumn(new DateColumn(BASE_MILLIS + 2000L));
        bad.addColumn(new BytesColumn("bytes".getBytes()));

        writeRecords(DEVICE_DIRTY2, measurements, 10, Arrays.asList(bad, good), null, true);

        assertEquals(1, countRecords(DEVICE_DIRTY2), "只有合法记录 c_str=ok 应当写入");
    }

    /**
     * 用 {@link IoTDBWriter.Job} 完成配置校验与切分，再由 Task 真正写入数据。
     *
     * <p>Task.startWrite 依赖 Job 阶段注入的 peerPluginName，因此 Job 必须显式
     * {@code setPeerPluginName("streamreader")}，否则会对 null 调用 equals 抛 NPE。</p>
     */
    private static void writeRecords(String device, List<String> measurements, int batchSize,
                                     List<Record> records, List<String> preSqls) {
        writeRecords(device, measurements, batchSize, records, preSqls, false);
    }

    private static void writeTableRecords(List<Record> records, int batchSize) {
        // 故意打乱类别顺序（FIELD 在 TAG 前）且与输入 Record 的列顺序不同：
        // 验证 IoTDB 接受任意类别顺序，以及 writer 按列名 metadata 取值。
        List<Map<String, Object>> columns = new ArrayList<Map<String, Object>>();
        columns.add(tableColumn("reading", "DOUBLE", "FIELD"));
        columns.add(tableColumn("site", "STRING", "TAG"));
        columns.add(tableColumn("time", "TIMESTAMP", null));
        columns.add(tableColumn("sensor", "STRING", "ATTRIBUTE"));
        columns.add(tableColumn("location", "STRING", "TAG"));

        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.USERNAME, USERNAME);
        parameters.put(Key.PASSWORD, PASSWORD);
        parameters.put(Key.HOST, IOTDB.getHost());
        parameters.put(Key.PORT, IOTDB.getMappedPort(THRIFT_PORT));
        parameters.put(Key.MODEL, "table");
        parameters.put(Key.DATABASE, TABLE_DATABASE);
        parameters.put(Key.TABLE, TABLE_NAME);
        parameters.put(Key.COLUMN, columns);
        parameters.put(Key.TIME_COLUMN_POSITION, 0);
        parameters.put(Key.BATCH_SIZE, batchSize);

        IoTDBWriter.Job job = new IoTDBWriter.Job();
        job.setPluginJobConf(Configuration.from(parameters));
        job.setPeerPluginName("streamreader");
        job.init();
        job.prepare();
        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size());

        IoTDBWriter.Task task = new IoTDBWriter.Task();
        task.setPluginJobConf(slices.get(0));
        task.setTaskPluginCollector(TestCollectors.noDirty());
        task.init();
        try {
            task.prepare();
            task.startWrite(TestRecords.receiver(records));
        } finally {
            task.destroy();
            job.destroy();
        }
    }

    private static void writeRecordsWithConfiguration(Configuration configuration, List<Record> records) {
        IoTDBWriter.Job job = new IoTDBWriter.Job();
        job.setPluginJobConf(configuration);
        job.setPeerPluginName("streamreader");
        job.init();
        job.prepare();
        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size());

        IoTDBWriter.Task task = new IoTDBWriter.Task();
        task.setPluginJobConf(slices.get(0));
        task.setTaskPluginCollector(TestCollectors.noDirty());
        task.init();
        try {
            task.prepare();
            task.startWrite(TestRecords.receiver(records));
        } finally {
            task.destroy();
            job.destroy();
        }
    }

    private static Map<String, Object> tableColumn(String name, String type, String category) {
        Map<String, Object> column = new LinkedHashMap<String, Object>();
        column.put("name", name);
        column.put("type", type);
        if (category != null) {
            column.put("category", category);
        }
        return column;
    }

    private static int columnIndex(List<String> columns, String name) {
        for (int i = 0; i < columns.size(); i++) {
            if (name.equalsIgnoreCase(columns.get(i))) {
                return i;
            }
        }
        throw new AssertionError("Missing result column " + name + " from " + columns);
    }

    /**
     * @param tolerateDirty true 时使用宽容收集器（只计数不报错），用于验证脏数据不会连带整批写失败
     */
    private static void writeRecords(String device, List<String> measurements, int batchSize,
                                     List<Record> records, List<String> preSqls, boolean tolerateDirty) {
        Configuration jobConf = buildWriterConfiguration(device, measurements, batchSize, preSqls);

        IoTDBWriter.Job job = new IoTDBWriter.Job();
        job.setPluginJobConf(jobConf);
        job.setPeerPluginName("streamreader");
        job.init();
        job.prepare();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单个设备应当只切分出一个 Task");

        IoTDBWriter.Task task = new IoTDBWriter.Task();
        task.setPluginJobConf(slices.get(0));
        task.setTaskPluginCollector(tolerateDirty ? TestCollectors.counting() : TestCollectors.noDirty());
        task.init();
        try {
            // 与框架顺序一致：Job.prepare 执行 preSql，Task.prepare 不再重复执行
            task.prepare();
            task.startWrite(TestRecords.receiver(records));
        } finally {
            task.destroy();
            job.destroy();
        }
    }

    private static Configuration buildWriterConfiguration(String device, List<String> measurements,
                                                         int batchSize, List<String> preSqls) {
        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.USERNAME, USERNAME);
        parameters.put(Key.PASSWORD, PASSWORD);
        parameters.put(Key.HOST, IOTDB.getHost());
        parameters.put(Key.PORT, IOTDB.getMappedPort(THRIFT_PORT));
        parameters.put(Key.VERSION, Version.V_1_0.name());
        parameters.put(Key.TIME_COLUMN_POSITION, 0);
        parameters.put(Key.DEVICE, device);
        parameters.put(Key.MEASUREMENTS, measurements);
        parameters.put(Key.BATCH_SIZE, batchSize);
        if (preSqls != null) {
            parameters.put(Key.PRE_SQL, preSqls);
        }
        return Configuration.from(parameters);
    }

    private static long countRecords(String device) throws Exception {
        Session session = openSession();
        try {
            // 用 count(*)：设备里未必存在 c_int 测点，指定测点名的 count 在无该序列时返回空结果集
            SessionDataSet dataSet = session.executeQueryStatement("select count(*) from " + device);
            long count = 0L;
            while (dataSet.hasNext()) {
                Field field = dataSet.next().getFields().get(0);
                count += field.getLongV();
            }
            dataSet.close();
            return count;
        } finally {
            session.close();
        }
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

    private static ITableSession openTableSession(String database) throws Exception {
        TableSessionBuilder builder = new TableSessionBuilder()
                .nodeUrls(Collections.singletonList(IOTDB.getHost() + ":" + IOTDB.getMappedPort(THRIFT_PORT)))
                .username(USERNAME)
                .password(PASSWORD);
        if (database != null) {
            builder.database(database);
        }
        return builder.build();
    }

    private static void setUpTableDatabase() {
        if (tableDatabaseReady) {
            return;
        }
        ITableSession tableSession = null;
        try {
            tableSession = openTableSession(null);
            tableSession.executeNonQueryStatement("CREATE DATABASE IF NOT EXISTS " + TABLE_DATABASE);
            tableSession.executeNonQueryStatement("USE \"" + TABLE_DATABASE + "\"");
            tableSession.executeNonQueryStatement("CREATE TABLE " + TABLE_NAME
                    + " (site STRING TAG, location STRING TAG, sensor STRING ATTRIBUTE, reading DOUBLE FIELD)");
            long regionBootstrapTimestamp = BASE_MILLIS;
            tableSession.executeNonQueryStatement("INSERT INTO " + TABLE_NAME
                    + " (time, site, location, sensor, reading) VALUES (" + regionBootstrapTimestamp
                    + ", 'seed', 'seed', 'seed', 0.0)");
            tableSession.executeNonQueryStatement("DELETE FROM " + TABLE_NAME
                    + " WHERE time = " + regionBootstrapTimestamp);
            tableDatabaseReady = true;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to prepare the IoTDB Table test database.", e);
        } finally {
            if (tableSession != null) {
                try {
                    tableSession.close();
                } catch (Exception e) {
                    throw new IllegalStateException("Failed to close the IoTDB Table setup session.", e);
                }
            }
        }
    }

    /**
     * 构造一个 {@code Column.Type.NULL} 的列。DataX 没有公开的 NullColumn 实现，
     * 这里用最小的匿名子类代替，专门覆盖 Writer 的 {@code case NULL} 分支。
     */
    private static final class NullColumnHolder {
        private static final Column NULL_COLUMN = new Column(null, Column.Type.NULL, 0) {
            @Override
            public Long asLong() {
                return null;
            }

            @Override
            public Double asDouble() {
                return null;
            }

            @Override
            public String asString() {
                return null;
            }

            @Override
            public java.util.Date asDate() {
                return null;
            }

            @Override
            public java.util.Date asDate(String dateFormat) {
                return null;
            }

            @Override
            public byte[] asBytes() {
                return null;
            }

            @Override
            public Boolean asBoolean() {
                return null;
            }

            @Override
            public java.math.BigDecimal asBigDecimal() {
                return null;
            }

            @Override
            public java.math.BigInteger asBigInteger() {
                return null;
            }
        };
    }

}
