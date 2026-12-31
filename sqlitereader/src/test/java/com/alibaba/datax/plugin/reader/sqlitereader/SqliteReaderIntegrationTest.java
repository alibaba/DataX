package com.alibaba.datax.plugin.reader.sqlitereader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.testsupport.JdbcAssertions;
import com.alibaba.datax.plugin.rdbms.testsupport.RdbmsConfigBuilder;
import com.alibaba.datax.plugin.rdbms.testsupport.RdbmsTestHarness;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * sqlitereader 集成测试：文件型数据库零容器，@TempDir 建库。
 * 直连 CommonRdbmsReader/CommonRdbmsWriter 路径复用 RdbmsTestHarness；
 * DATE/TIME 覆写与只读语义走插件自身的 Task/URL 规则。
 */
@DisplayName("sqlitereader 集成测试")
public class SqliteReaderIntegrationTest {

    @TempDir
    Path tempDir;

    private String jdbcUrl(String fileName) {
        return "jdbc:sqlite:" + tempDir.resolve(fileName).toAbsolutePath();
    }

    private void exec(String url, String... sqls) throws Exception {
        try (Connection c = DriverManager.getConnection(url);
             Statement s = c.createStatement()) {
            for (String sql : sqls) {
                s.execute(sql);
            }
        }
    }

    @Test
    @DisplayName("table 模式读取：基本类型往返一致")
    public void readBasicTypes() throws Exception {
        String url = jdbcUrl("basic.db");
        exec(url, "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, amt REAL, flag BOOLEAN, raw BLOB)",
                "INSERT INTO t VALUES (1,'alice',95.5,1,X'0102')",
                "INSERT INTO t VALUES (2,'bob',-3.25,0,X'FF')");

        Configuration conf = RdbmsConfigBuilder.reader()
                .username("").password("")
                .jdbcUrl(url).table("t")
                .columns("id", "name", "amt", "flag")
                .build();
        // 框架必填校验：username/password 用占位串（插件壳里由 fillAnonymousAuth 补）
        conf.set("username", "anonymous");
        conf.set("password", "anonymous");

        List<Record> rows = RdbmsTestHarness.read(DataBaseType.SQLite, conf);
        assertEquals(2, rows.size());
        assertEquals(1L, rows.get(0).getColumn(0).asLong());
        assertEquals("alice", rows.get(0).getColumn(1).asString());
        assertEquals(95.5, rows.get(0).getColumn(2).asDouble(), 1e-9);
        assertEquals(Boolean.TRUE, rows.get(0).getColumn(3).asBoolean());
    }

    @Test
    @DisplayName("指定 mandatoryEncoding 时区分 SQL NULL、空字符串和非 ASCII 文本")
    public void readNullableTextWithMandatoryEncoding() throws Exception {
        String url = jdbcUrl("encoded.db");
        exec(url, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
                "INSERT INTO t VALUES (1,'杭州'),(2,NULL),(3,'')");

        Configuration conf = RdbmsConfigBuilder.reader()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).querySql("SELECT v FROM t ORDER BY id")
                .build();
        conf.set("mandatoryEncoding", "UTF-8");

        List<Record> rows = RdbmsTestHarness.read(DataBaseType.SQLite, conf);
        assertEquals(3, rows.size());
        assertEquals("杭州", rows.get(0).getColumn(0).asString());
        assertNull(rows.get(1).getColumn(0).asString());
        assertEquals("", rows.get(2).getColumn(0).asString());
    }

    @Test
    @DisplayName("where 过滤与 querySql 模式")
    public void readWhereAndQuerySql() throws Exception {
        String url = jdbcUrl("where.db");
        exec(url, "CREATE TABLE t(id INTEGER, v TEXT)",
                "INSERT INTO t VALUES (1,'a'),(2,'b'),(3,'c')");

        Configuration whereConf = RdbmsConfigBuilder.reader()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).table("t").columns("id", "v").where("id >= 2")
                .build();
        assertEquals(2, RdbmsTestHarness.read(DataBaseType.SQLite, whereConf).size());

        Configuration queryConf = RdbmsConfigBuilder.reader()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).querySql("SELECT v FROM t WHERE id = 3")
                .build();
        List<Record> rows = RdbmsTestHarness.read(DataBaseType.SQLite, queryConf);
        assertEquals(1, rows.size());
        assertEquals("c", rows.get(0).getColumn(0).asString());
    }

    @Test
    @DisplayName("splitPk 整型切分：并集不重不漏（含负数与空洞）")
    public void splitPkCoversAllRows() throws Exception {
        String url = jdbcUrl("split.db");
        List<String> inserts = new ArrayList<String>();
        Set<Long> expected = new HashSet<Long>();
        for (long id = -10; id <= 100; id += 7) {
            inserts.add("INSERT INTO t VALUES (" + id + ",'v" + id + "')");
            expected.add(id);
        }
        exec(url, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
        exec(url, inserts.toArray(new String[0]));

        Configuration conf = RdbmsConfigBuilder.reader()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).table("t").columns("id", "v").splitPk("id")
                .fetchSize(1000)
                .build();
        List<Record> rows = RdbmsTestHarness.read(DataBaseType.SQLite, conf, 3, 1000);
        Set<Long> actual = new HashSet<Long>();
        for (Record r : rows) {
            assertTrue(actual.add(r.getColumn(0).asLong()), "splitPk 切分出现重复行: " + r.getColumn(0));
        }
        assertEquals(expected, actual);
    }

    @Test
    @DisplayName("DATE/TIME 列混存文本与 epoch 毫秒：按字符串读取不报错")
    public void mixedDateStorageReadsAsString() throws Exception {
        String url = jdbcUrl("dates.db");
        exec(url, "CREATE TABLE t(id INTEGER PRIMARY KEY, d DATE, tm TIME, ts TIMESTAMP)",
                // 外部工具风格的文本日期
                "INSERT INTO t VALUES (1,'2026-01-02','03:04:05','2026-01-02 03:04:05')",
                // xerial 默认 setDate 风格的 epoch 毫秒
                "INSERT INTO t VALUES (2,1767283200000,-17755000,'2026-01-03 04:05:06')");

        Configuration conf = RdbmsConfigBuilder.reader()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).table("t").columns("id", "d", "tm", "ts")
                .build();
        conf.set("fetchSize", 1000);

        // 走插件 Task（SqliteCommonReader 覆写 DATE/TIME → StringColumn）
        CommonRdbmsReader.Job job = new CommonRdbmsReader.Job(DataBaseType.SQLite);
        job.init(conf);
        List<Configuration> slices = job.split(conf, 1);
        List<Record> rows = new ArrayList<Record>();
        for (Configuration slice : slices) {
            SqliteCommonReader.Task task = new SqliteCommonReader.Task(DataBaseType.SQLite, 0, 0);
            task.init(slice);
            com.alibaba.datax.common.testdoubles.CollectingRecordSender sender =
                    new com.alibaba.datax.common.testdoubles.CollectingRecordSender();
            task.startRead(slice, sender, com.alibaba.datax.common.testdoubles.TestCollectors.noDirty(), 1000);
            rows.addAll(sender.getRecords());
        }
        assertEquals(2, rows.size());
        assertEquals("2026-01-02", rows.get(0).getColumn(1).asString());
        assertEquals("03:04:05", rows.get(0).getColumn(2).asString());
        // TIMESTAMP 走框架 DateColumn 分支，两种存储形态都能解析。
        // DateColumn.asString 按 DataX 默认时区 GMT+8 格式化（ColumnCast.DateCast），
        // 断言用同一时区构造期望值，不依赖 CI 机器时区（GitHub runner 是 UTC）。
        String expectedTs = org.apache.commons.lang3.time.DateFormatUtils.format(
                java.sql.Timestamp.valueOf("2026-01-02 03:04:05"),
                "yyyy-MM-dd HH:mm:ss", java.util.TimeZone.getTimeZone("GMT+8"));
        assertEquals(expectedTs, rows.get(0).getColumn(3).asString());
        // epoch 毫秒形态的 DATE/TIME 原样字符串传递（不丢数据，语义由下游决定）
        assertEquals("1767283200000", rows.get(1).getColumn(1).asString());
    }

    @Test
    @DisplayName("reader URL 默认只读：文件不存在报错、写被拒绝")
    public void readerUrlIsReadOnly() throws Exception {
        String missing = jdbcUrl("missing.db");
        String readerUrl = DataBaseType.SQLite.appendJDBCSuffixForReader(missing);
        assertTrue(readerUrl.contains("open_mode=1"));
        // SQLITE_CANTOPEN：不会默默建空库
        assertThrows(java.sql.SQLException.class, () -> DriverManager.getConnection(readerUrl));

        String url = jdbcUrl("ro.db");
        exec(url, "CREATE TABLE t(x INT)");
        try (Connection c = DriverManager.getConnection(DataBaseType.SQLite.appendJDBCSuffixForReader(url));
             Statement s = c.createStatement()) {
            java.sql.SQLException e = assertThrows(java.sql.SQLException.class,
                    () -> s.execute("INSERT INTO t VALUES (1)"));
            assertTrue(e.getMessage().contains("SQLITE_READONLY"), e.getMessage());
        }
    }

    @Test
    @DisplayName("用户已写 open_mode/date_class 时让位（#1071 口径）")
    public void userUrlPropertiesWin() {
        String url = jdbcUrl("x.db") + "?open_mode=2&date_class=INTEGER";
        String actual = DataBaseType.SQLite.appendJDBCSuffixForReader(url);
        assertTrue(actual.contains("open_mode=2"));
        assertTrue(actual.contains("date_class=INTEGER"));
        assertTrue(!actual.contains("open_mode=1"));
        assertTrue(!actual.contains("date_class=TEXT"));
        // 未配置的属性仍会补上
        assertTrue(actual.contains("date_string_format="));
    }

    @Test
    @DisplayName("TEXT 日期读写回环：sqlitewriter 写入的日期外部工具可读")
    public void textDateRoundTrip() throws Exception {
        String url = jdbcUrl("roundtrip.db");
        String writerUrl = DataBaseType.SQLite.appendJDBCSuffixForWriter(url);
        exec(writerUrl, "CREATE TABLE t(id INTEGER PRIMARY KEY, d DATE, ts TIMESTAMP)");
        try (Connection c = DriverManager.getConnection(writerUrl);
             java.sql.PreparedStatement p = c.prepareStatement("INSERT INTO t VALUES (?,?,?)")) {
            p.setInt(1, 1);
            p.setDate(2, java.sql.Date.valueOf("2026-01-02"));
            p.setTimestamp(3, java.sql.Timestamp.valueOf("2026-01-02 03:04:05"));
            p.execute();
        }
        // 裸连接（外部工具视角）读回：必须是文本而不是 epoch 毫秒
        try (Connection c = DriverManager.getConnection(url)) {
            JdbcAssertions.assertRows(c, "SELECT typeof(d), d, ts FROM t",
                    new String[]{"text", "2026-01-02 00:00:00", "2026-01-02 03:04:05"});
        }
    }
}