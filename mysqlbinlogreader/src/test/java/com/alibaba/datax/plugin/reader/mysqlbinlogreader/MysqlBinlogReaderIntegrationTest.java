package com.alibaba.datax.plugin.reader.mysqlbinlogreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.JobPluginCollector;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.testsupport.containers.DataxContainers;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * mysqlbinlogreader 真实 MySQL 集成测试（Podman rootful + Testcontainers）。
 *
 * <p>模式：Job.init 固化 latest 位点 → 后台线程 startRead → 主线程写入 DML →
 * stopWhenCatchUp 收口 → 对账 Record 序列。本机无 Docker 时自动跳过。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("mysqlbinlogreader 真实数据库集成测试")
public class MysqlBinlogReaderIntegrationTest {

    private static final String DATABASE = "binlog_it";
    private static final String USERNAME = DataxContainers.USERNAME;
    private static final String PASSWORD = DataxContainers.PASSWORD;
    private static final String TABLE = "orders";

    @Container
    private static final MySQLContainer<?> MYSQL = DataxContainers.mysql(DATABASE);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        // 每个用例独立表（类内方法序不确定，DDL 用例改列不得污染其它用例）；复制/RELOAD 权限 root 授予
        try (Connection conn = DriverManager.getConnection(MYSQL.getJdbcUrl(), "root", MYSQL.getPassword());
             Statement stmt = conn.createStatement()) {
            stmt.execute("GRANT REPLICATION SLAVE, REPLICATION CLIENT, RELOAD ON *.* TO '" + USERNAME + "'@'%'");
            stmt.execute("FLUSH PRIVILEGES");
        }
    }

    @org.junit.jupiter.api.BeforeEach
    public void createFreshTable() throws Exception {
        try (Connection conn = open(); Statement stmt = conn.createStatement()) {
            stmt.execute("DROP TABLE IF EXISTS " + TABLE);
            stmt.execute("CREATE TABLE " + TABLE + " ("
                    + "id INT NOT NULL PRIMARY KEY,"
                    + "amount DECIMAL(20,6) NOT NULL,"
                    + "big BIGINT UNSIGNED NOT NULL,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "gmt DATETIME NOT NULL"
                    + ") DEFAULT CHARSET=utf8mb4");
        }
    }

    private static Connection open() throws Exception {
        return DriverManager.getConnection(MYSQL.getJdbcUrl(), USERNAME, PASSWORD);
    }

    private static Map<String, Object> connConf(Map<String, Object> extra) {
        Map<String, Object> c = new LinkedHashMap<String, Object>();
        c.put("jdbcUrl", Arrays.asList(MYSQL.getJdbcUrl()));
        c.put("username", USERNAME);
        c.put("password", PASSWORD);
        c.put("database", Arrays.asList(DATABASE));
        c.put("table", Arrays.asList(TABLE));
        if (extra != null) {
            c.putAll(extra);
        }
        return c;
    }

    private static Configuration jobConf(Map<String, Object> connExtra, Map<String, Object> rootExtra) {
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("column", Arrays.asList("__db__", "__table__", "__op__", "id", "amount", "big", "name", "gmt",
                "__event_time__", "__binlog_file__", "__binlog_pos__"));
        root.put("connection", Arrays.asList(connConf(connExtra)));
        root.put("stopWhenCatchUp", true);
        root.put("connectTimeoutSeconds", 3); // catch-up 静默窗口收紧，测试快速收口
        // 时区固定用 JVM 默认（timeZone 参数已移除）：集成用例只断言日期非空，不依赖具体时区
        if (rootExtra != null) {
            root.putAll(rootExtra);
        }
        return Configuration.from(root);
    }

    /** 完整生命周期跑一遍，返回 records。写入动作在 reader 启动后由 writer 回调执行。 */
    private static List<Record> run(Configuration conf, SqlAction writer) throws Exception {
        MysqlBinlogReader.Job job = new MysqlBinlogReader.Job();
        job.setPluginJobConf(conf);
        job.setJobPluginCollector(new MapCollector());
        job.init();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size());

        MysqlBinlogReader.Task task = new MysqlBinlogReader.Task();
        task.setPluginJobConf(slices.get(0));
        task.setTaskPluginCollector(TestCollectors.noDirty());
        task.setTaskGroupId(0);
        task.setTaskId(0);
        task.init();

        CollectingRecordSender sender = new CollectingRecordSender();
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Future<?> reading = pool.submit((Callable<Void>) () -> {
                task.startRead(sender);
                return null;
            });
            // 给 reader 建连留出时间（latest 已固化，写入不会丢）
            Thread.sleep(1500);
            writer.run();
            reading.get(90, TimeUnit.SECONDS); // stopWhenCatchUp 收口
        } finally {
            task.destroy();
            pool.shutdownNow();
            job.post();
            job.destroy();
        }
        return sender.getRecords();
    }

    interface SqlAction {
        void run() throws Exception;
    }

    private static void exec(String... sqls) throws Exception {
        try (Connection conn = open(); Statement stmt = conn.createStatement()) {
            for (String sql : sqls) {
                stmt.execute(sql);
            }
        }
    }

    // ── 主链路 ────────────────────────────────────────────────

    @Test
    @DisplayName("INSERT/UPDATE/DELETE 混合：op 序列、UPDATE 双行、DECIMAL/unsigned 保精度")
    public void testMixedDml() throws Exception {
        exec("TRUNCATE TABLE " + TABLE);
        List<Record> records = run(jobConf(null, null), () -> exec(
                "INSERT INTO " + TABLE + " VALUES (1, 12345.678901, 18446744073709551615, '中文', '2026-12-12 08:00:00')",
                "UPDATE " + TABLE + " SET name='updated' WHERE id=1",
                "DELETE FROM " + TABLE + " WHERE id=1"));

        // INSERT 1 + UPDATE 2 + DELETE 1 = 4
        assertEquals(4, records.size(), dump(records));
        assertEquals("INSERT", records.get(0).getColumn(2).asString());
        assertEquals("UPDATE_BEFORE", records.get(1).getColumn(2).asString());
        assertEquals("UPDATE_AFTER", records.get(2).getColumn(2).asString());
        assertEquals("DELETE", records.get(3).getColumn(2).asString());

        Record insert = records.get(0);
        assertEquals(DATABASE, insert.getColumn(0).asString());
        assertEquals(TABLE, insert.getColumn(1).asString());
        assertEquals(1L, insert.getColumn(3).asLong().longValue());
        assertEquals("12345.678901", insert.getColumn(4).asString());          // DECIMAL → string
        assertEquals("18446744073709551615", insert.getColumn(5).asString());  // unsigned BIGINT → string
        assertEquals("中文", insert.getColumn(6).asString());
        assertNotNull(insert.getColumn(7).asDate());
        assertTrue(insert.getColumn(8).asLong() > 0);                           // __event_time__ ms

        // UPDATE 双行共享 (file,pos)
        assertEquals(records.get(1).getColumn(9).asString(), records.get(2).getColumn(9).asString());
        assertEquals(records.get(1).getColumn(10).asLong(), records.get(2).getColumn(10).asLong());
        assertEquals("中文", records.get(1).getColumn(6).asString());
        assertEquals("updated", records.get(2).getColumn(6).asString());
        // DELETE 前镜像
        assertEquals("updated", records.get(3).getColumn(6).asString());
    }

    @Test
    @DisplayName("emitUpdateBefore=false 只输出 AFTER；emitDelete=false 跳过 DELETE")
    public void testOutputSwitches() throws Exception {
        exec("TRUNCATE TABLE " + TABLE);
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("emitUpdateBefore", false);
        root.put("emitDelete", false);
        List<Record> records = run(jobConf(null, root), () -> exec(
                "INSERT INTO " + TABLE + " VALUES (2, 1.5, 1, 'a', '2026-01-01 00:00:00')",
                "UPDATE " + TABLE + " SET name='b' WHERE id=2",
                "DELETE FROM " + TABLE + " WHERE id=2"));
        assertEquals(2, records.size(), dump(records));
        assertEquals("INSERT", records.get(0).getColumn(2).asString());
        assertEquals("UPDATE_AFTER", records.get(1).getColumn(2).asString());
    }

    @Test
    @DisplayName("时间窗口：endTimestampMillis 之后的事务不输出")
    public void testTimestampWindow() throws Exception {
        exec("TRUNCATE TABLE " + TABLE);
        // 时序：先起 reader（latest 固化于当前位点）→ sleep 3s 写 'in'（必在起点之后）
        // → sleep 6s 写 'out'。end = 'in' 提交时刻（DB 时钟上界）+ 3s，落在两批之间。
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("stopWhenCatchUp", false); // 由 end 收口
        // end 用 DB 时钟 + 5s（容器与宿主时钟可能有偏差，不用 System.currentTimeMillis 定边界）
        long dbNow;
        try (Connection conn = open(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT UNIX_TIMESTAMP()")) {
            rs.next();
            dbNow = rs.getLong(1) * 1000L;
        }
        Map<String, Object> connExtra = new LinkedHashMap<String, Object>();
        connExtra.put("endTimestampMillis", dbNow + 6000);
        List<Record> records = run(jobConf(connExtra, root), () -> {
            Thread.sleep(3000);  // reader 建连 ~1.5s（慢机器留裕量）后写 'in'（提交秒 ≈ dbNow+3~4 < end）
            exec("INSERT INTO " + TABLE + " VALUES (3, 1, 1, 'in', '2026-01-01 00:00:00')");
            Thread.sleep(9000);  // 'out' 提交秒 ≈ dbNow+12 >= end，不输出且收口
            exec("INSERT INTO " + TABLE + " VALUES (4, 1, 1, 'out', '2026-01-01 00:00:00')");
        });
        assertEquals(1, records.size(), dump(records));
        assertEquals("in", records.get(0).getColumn(6).asString());
    }

    @Test
    @DisplayName("窗口中途 DDL：ADD COLUMN 不影响既有投影，DROP 投影列输出 null")
    public void testDdlMidWindow() throws Exception {
        exec("TRUNCATE TABLE " + TABLE);
        List<Record> records = run(jobConf(null, null), () -> {
            exec("INSERT INTO " + TABLE + " VALUES (5, 1, 1, 'before-ddl', '2026-01-01 00:00:00')");
            exec("ALTER TABLE " + TABLE + " ADD COLUMN extra INT DEFAULT 0");
            exec("INSERT INTO " + TABLE + " VALUES (6, 1, 1, 'after-add', '2026-01-01 00:00:00', 9)");
            exec("ALTER TABLE " + TABLE + " DROP COLUMN name");
            exec("INSERT INTO " + TABLE + " (id, amount, big, gmt) VALUES (7, 1, 1, '2026-01-01 00:00:00')");
        });
        assertEquals(3, records.size(), dump(records));
        assertEquals("before-ddl", records.get(0).getColumn(6).asString());
        assertEquals("after-add", records.get(1).getColumn(6).asString());
        // name 被 DROP → null
        assertTrue(records.get(2).getColumn(6).getRawData() == null, dump(records));
    }

    @Test
    @DisplayName("异构分表：缺列输出 null；业务列全 null 直接报错")
    public void testHeterogeneousTables() throws Exception {
        exec("TRUNCATE TABLE " + TABLE,
                "DROP TABLE IF EXISTS orders_ext",
                "CREATE TABLE orders_ext (id INT PRIMARY KEY, amount DECIMAL(20,6), memo VARCHAR(32))",
                "DROP TABLE IF EXISTS orders_alien",
                "CREATE TABLE orders_alien (pk INT PRIMARY KEY, payload VARCHAR(32))");
        // 投影 id/amount/name：orders_ext 缺 name → 该列 null，其余正常
        Map<String, Object> connExtra = new LinkedHashMap<String, Object>();
        connExtra.put("table", Arrays.asList("orders", "orders_ext"));
        List<Record> records = run(jobConf(connExtra, null), () -> exec(
                "INSERT INTO orders_ext VALUES (10, 2.5, 'x')"));
        assertEquals(1, records.size(), dump(records));
        assertEquals(10L, records.get(0).getColumn(3).asLong().longValue());
        assertEquals("2.500000", records.get(0).getColumn(4).asString());
        assertTrue(records.get(0).getColumn(6).getRawData() == null, dump(records)); // name 缺列 null

        // orders_alien 无任何投影列 → 全 null → Task 失败
        Map<String, Object> alienConn = new LinkedHashMap<String, Object>();
        alienConn.put("table", Arrays.asList("orders_alien"));
        try {
            run(jobConf(alienConn, null), () -> exec(
                    "INSERT INTO orders_alien VALUES (1, 'y')"));
            org.junit.jupiter.api.Assertions.fail("业务列全 null 应当报错");
        } catch (java.util.concurrent.ExecutionException e) {
            assertTrue(String.valueOf(e.getCause()).contains("均为 null"), String.valueOf(e.getCause()));
        }
        exec("DROP TABLE IF EXISTS orders_ext", "DROP TABLE IF EXISTS orders_alien");
    }

    @Test
    @DisplayName("时间戳起点跨文件定位：binary/reverse 均只读目标文件起，不拉早期文件")
    public void testTimestampSeekAcrossFiles() throws Exception {
        exec("TRUNCATE TABLE " + TABLE);
        exec("INSERT INTO " + TABLE + " VALUES (20, 1, 1, 'old', '2026-01-01 00:00:00')");
        exec("FLUSH BINARY LOGS");           // old 落入旧文件
        Thread.sleep(1200);                  // 保证 old 的秒 < start
        long startSeconds = dbNowSeconds();
        exec("INSERT INTO " + TABLE + " VALUES (21, 1, 1, 'mid', '2026-01-01 00:00:00')");
        exec("FLUSH BINARY LOGS");           // mid 落入中间文件
        Thread.sleep(1200);
        exec("INSERT INTO " + TABLE + " VALUES (22, 1, 1, 'new', '2026-01-01 00:00:00')");

        for (String mode : new String[]{"binary", "reverse"}) {
            Map<String, Object> connExtra = new LinkedHashMap<String, Object>();
            connExtra.put("startTimestampMillis", startSeconds * 1000L);
            connExtra.put("seekMode", mode);
            List<Record> records = run(jobConf(connExtra, null), () -> { });
            assertEquals(2, records.size(), mode + " 应只读 mid/new：" + dump(records));
            assertEquals("mid", records.get(0).getColumn(6).asString());
            assertEquals("new", records.get(1).getColumn(6).asString());
        }
    }

    private static long dbNowSeconds() throws Exception {
        try (Connection conn = open(); Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT UNIX_TIMESTAMP()")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    @Test
    @DisplayName("正则过滤：未命中表的变更不输出但位点推进")
    public void testRegexFilter() throws Exception {
        exec("TRUNCATE TABLE " + TABLE,
                "CREATE TABLE IF NOT EXISTS noise (id INT PRIMARY KEY)");
        Map<String, Object> connExtra = new LinkedHashMap<String, Object>();
        connExtra.put("table", Arrays.asList("orders")); // 精确正则，noise 不命中
        List<Record> records = run(jobConf(connExtra, null), () -> exec(
                "INSERT INTO noise VALUES (1)",
                "INSERT INTO " + TABLE + " VALUES (8, 1, 1, 'hit', '2026-01-01 00:00:00')",
                "INSERT INTO noise VALUES (2)"));
        assertEquals(1, records.size(), dump(records));
        assertEquals("hit", records.get(0).getColumn(6).asString());
        exec("DROP TABLE IF EXISTS noise");
    }

    // ── 配置/服务端错误路径 ────────────────────────────────────

    @Test
    @DisplayName("外层凭据直接报错")
    public void testRootCredentialsRejected() {
        Configuration conf = jobConf(null, null);
        conf.set("username", USERNAME);
        conf.set("password", PASSWORD);
        MysqlBinlogReader.Job job = new MysqlBinlogReader.Job();
        job.setPluginJobConf(conf);
        DataXException e = assertThrows(DataXException.class, job::init);
        assertTrue(e.getMessage().contains("connection 内"), e.getMessage());
    }

    @Test
    @DisplayName("起点文件已 purge：init 失败并提示最早可用文件")
    public void testPurgedStartFails() throws Exception {
        exec("FLUSH BINARY LOGS");
        Configuration conf = jobConf(null, null);
        conf.set("connection[0].startBinlogFile", "mysql-bin.000000-nonexist");
        conf.set("connection[0].startBinlogPosition", 4);
        MysqlBinlogReader.Job job = new MysqlBinlogReader.Job();
        job.setPluginJobConf(conf);
        DataXException e = assertThrows(DataXException.class, job::init);
        assertTrue(e.getMessage().contains("最早可用"), e.getMessage());
    }

    private static String dump(List<Record> records) {
        StringBuilder sb = new StringBuilder();
        for (Record r : records) {
            sb.append(r.toString()).append('\n');
        }
        return sb.toString();
    }

    /** 简易 JobPluginCollector：内存 Map 存 collectMessage。 */
    private static class MapCollector implements JobPluginCollector {
        private final Map<String, List<String>> messages = new LinkedHashMap<String, List<String>>();

        @Override
        public Map<String, List<String>> getMessage() {
            return messages;
        }

        @Override
        public List<String> getMessage(String key) {
            return messages.get(key);
        }
    }
}