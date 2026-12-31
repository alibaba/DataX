package com.alibaba.datax.plugin.writer.adbpgwriter;

import com.alibaba.datax.common.element.ColumnCast;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.writer.adbpgwriter.copy.Adb4pgClientProxy;
import com.alibaba.datax.testsupport.containers.DataxContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.List;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ADB PG Writer 的 Stage-2 集成测试：直接驱动 AdbpgWriter.Job/Task 真实代码路径，
 * 验证 issue #2587 修复（Oracle DATE 带时分秒写 date 列报 Date transform error）
 * 与日期时间族空串语义。
 *
 * <p><b>为什么用 Greenplum 而不是原生 PostgreSQL</b>：没有公开的 ADB PG 镜像；
 * adb4pgclient SDK 建连时无条件执行 GP 专有 SET gp_autostats_mode / optimizer，
 * 原生 PG 直接拒绝连接。Greenplum 6 与 ADB PG 6.x 同内核谱系（PG 9.4），
 * 接受这两条 SET，因此本测试使用<b>未经任何修改的原版 adb4pgclient jar</b>，
 * 走真实生产写入路径（COPY ... CSV）。
 *
 * <p>本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("ADB PG Writer 真实数据库集成测试（Greenplum 6 容器）")
public class AdbpgWriterIntegrationTest {

    private static final String TABLE = "it_adbpg_types";

    @Container
    private static final GenericContainer<?> GREENPLUM = DataxContainers.greenplum();

    private static TimeZone originalDefault;

    @BeforeAll
    static void setUpDatabase() throws Exception {
        // 运行时由 core Engine 入口绑定；测试里自行绑定，启用字符串→日期解析，
        // 不依赖其它测试类的初始化顺序
        ColumnCast.bind(Configuration.newDefault());
        // 与 DataX DateCast/StringCast 默认 common.column.timeZone 一致，保证截断结果确定
        originalDefault = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("GMT+8"));
        // 端口监听早于 master 完成启动（会报 "the database system is starting up"），
        // 轮询 JDBC 直到真正可用
        long deadline = System.currentTimeMillis() + 60_000;
        SQLException last = null;
        while (System.currentTimeMillis() < deadline) {
            try (Connection connection = openConnection();
                 Statement statement = connection.createStatement()) {
                statement.execute("SELECT 1");
                last = null;
                break;
            } catch (SQLException e) {
                last = e;
                Thread.sleep(500);
            }
        }
        if (last != null) {
            throw last;
        }
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("CREATE TABLE " + TABLE + " ("
                    + "id int, d date, t time, ts timestamp, s varchar(64))");
        }
    }

    @AfterAll
    static void tearDownDatabase() throws Exception {
        TimeZone.setDefault(originalDefault);
        if (!GREENPLUM.isRunning()) {
            return;
        }
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
        }
    }

    @BeforeEach
    void truncate() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("TRUNCATE " + TABLE);
        }
    }

    @Test
    @DisplayName("#2587 核心缺陷：DATETIME（含时分秒/午夜）写 date 列截断为 yyyy-MM-dd，不再报 Date transform error")
    void datetimeToDateTruncation() throws Exception {
        write(conf("id", "d"), Arrays.asList(
                TestRecords.row(101L, Timestamp.valueOf("2026-12-08 10:30:45")),
                TestRecords.row(102L, Timestamp.valueOf("2026-12-08 00:00:00"))));
        assertEquals("2026-12-08", queryString("SELECT d FROM " + TABLE + " WHERE id = 101", "d"));
        assertEquals("2026-12-08", queryString("SELECT d FROM " + TABLE + " WHERE id = 102", "d"));
    }

    @Test
    @DisplayName("DATE 子类型写 date 列：日期不变")
    void dateSubTypeToDate() throws Exception {
        write(conf("id", "d"), Arrays.asList(
                TestRecords.row(201L, java.sql.Date.valueOf("2026-12-08"))));
        assertEquals("2026-12-08", queryString("SELECT d FROM " + TABLE + " WHERE id = 201", "d"));
    }

    @Test
    @DisplayName("DATETIME 写 timestamp 列：保留完整 datetime（行为不变）")
    void datetimeToTimestamp() throws Exception {
        write(conf("id", "ts"), Arrays.asList(
                TestRecords.row(301L, Timestamp.valueOf("2026-12-08 10:30:45"))));
        assertEquals("2026-12-08 10:30:45", queryString("SELECT ts FROM " + TABLE + " WHERE id = 301", "ts"));
    }

    @Test
    @DisplayName("DATETIME 写 time 列：截取 HH:mm:ss（同根因：SDK Time.valueOf 只接受 HH:mm:ss）")
    void datetimeToTime() throws Exception {
        write(conf("id", "t"), Arrays.asList(
                TestRecords.row(401L, Timestamp.valueOf("2026-12-08 10:30:45"))));
        assertEquals("10:30:45", queryString("SELECT t FROM " + TABLE + " WHERE id = 401", "t"));
    }

    @Test
    @DisplayName("空串写 date/time/timestamp 列：按 null 落库（v2 语义，不依赖 emptyAsNull）")
    void emptyStringToNull() throws Exception {
        write(conf("id", "d", "t", "ts"), Arrays.asList(
                TestRecords.row(501L, "", "", "")));
        String row = "SELECT d, t, ts FROM " + TABLE + " WHERE id = 501";
        assertNull(queryString(row, "d"));
        assertNull(queryString(row, "t"));
        assertNull(queryString(row, "ts"));
    }

    @Test
    @DisplayName("null 值写 date/timestamp 列：按 null 落库")
    void nullToNull() throws Exception {
        Record record = TestRecords.record();
        record.addColumn(new com.alibaba.datax.common.element.LongColumn(601L));
        record.addColumn(new DateColumn());
        record.addColumn(new StringColumn((String) null));
        write(conf("id", "d", "ts"), Arrays.asList(record));
        String row = "SELECT d, ts FROM " + TABLE + " WHERE id = 601";
        assertNull(queryString(row, "d"));
        assertNull(queryString(row, "ts"));
    }

    @Test
    @DisplayName("空串写 varchar 列：保留空串（emptyAsNull 默认 false，字符串列语义不受本修复影响）")
    void varcharEmptyPreserved() throws Exception {
        write(conf("id", "s"), Arrays.asList(TestRecords.row(701L, "")));
        assertEquals("", queryString("SELECT s FROM " + TABLE + " WHERE id = 701", "s"));
    }

    @Test
    @DisplayName("字符串 datetime 写 date 列：截断（transformer / varchar 来源）")
    void stringDatetimeToDate() throws Exception {
        write(conf("id", "d"), Arrays.asList(
                TestRecords.row(801L, "2026-12-08 10:30:45")));
        assertEquals("2026-12-08", queryString("SELECT d FROM " + TABLE + " WHERE id = 801", "d"));
    }

    // ---------- helpers ----------

    private static Configuration conf(String... columns) {
        StringBuilder cols = new StringBuilder();
        for (String column : columns) {
            if (cols.length() > 0) {
                cols.append(',');
            }
            cols.append('"').append(column).append('"');
        }
        return Configuration.from("{"
                + "\"username\":\"" + DataxContainers.GREENPLUM_USERNAME + "\","
                // trust 免密，密码任意非空即可（配置校验要求必填）
                + "\"password\":\"" + DataxContainers.GREENPLUM_USERNAME + "\","
                + "\"host\":\"" + GREENPLUM.getHost() + "\","
                + "\"port\":\"" + GREENPLUM.getMappedPort(DataxContainers.GREENPLUM_PORT) + "\","
                + "\"database\":\"" + DataxContainers.GREENPLUM_DATABASE + "\","
                + "\"schema\":\"public\","
                + "\"table\":\"" + TABLE + "\","
                + "\"column\":[" + cols + "]"
                + "}");
    }

    /**
     * 完整写入流水线：Job.init/prepare → split(1) → Task.init/startWrite → post/destroy。
     * 任何脏数据立即 AssertionError（TestCollectors.noDirty）。
     */
    private static void write(Configuration jobConf, List<Record> records) throws Exception {
        AdbpgWriter.Job job = new AdbpgWriter.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        job.prepare();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单表写入应当只切分出一个 Task");

        AdbpgWriter.Task task = new AdbpgWriter.Task();
        task.setPluginJobConf(slices.get(0));
        task.setTaskPluginCollector(TestCollectors.noDirty());
        task.init();
        try {
            task.startWrite(TestRecords.receiver(records));
        } finally {
            stopSdkClient(task);
            task.post();
            task.destroy();
            job.post();
            job.destroy();
        }
    }

    /**
     * 回收 SDK 客户端：adb4pgclient 的提交线程池是<b>非守护线程</b>（keepAlive=0），
     * 而 AdbpgWriter.Task.destroy() 目前为空、生产路径靠 DataX 进程 System.exit 兜底；
     * 测试 JVM 不退出，必须显式 closeResource()，否则 surefire fork 挂起。
     * （destroy() 的资源泄漏是独立问题，另行跟踪，不在 #2587 修复内顺手改。）
     */
    private static void stopSdkClient(AdbpgWriter.Task task) throws Exception {
        Field field = AdbpgWriter.Task.class.getDeclaredField("adb4pgClientProxy");
        field.setAccessible(true);
        Adb4pgClientProxy proxy = (Adb4pgClientProxy) field.get(task);
        if (proxy != null) {
            proxy.closeResource();
        }
    }

    private static Connection openConnection() throws SQLException {
        return DriverManager.getConnection(DataxContainers.greenplumJdbcUrl(GREENPLUM),
                DataxContainers.GREENPLUM_USERNAME, DataxContainers.GREENPLUM_USERNAME);
    }

    /** 取单行单列的字符串值；SQL NULL 返回 null（getString + wasNull，避免时区/类型转换干扰）。 */
    private static String queryString(String sql, String column) throws SQLException {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery(sql)) {
            assertTrue(resultSet.next(), "期望查到一行: " + sql);
            String value = resultSet.getString(column);
            return resultSet.wasNull() ? null : value;
        }
    }
}