package com.alibaba.datax.plugin.reader.duckdbreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * duckdbreader 集成测试：文件型数据库零容器，@TempDir 建库。
 * 覆盖基本类型、splitPk、复合类型 JSON 投影（table 模式）与 querySql 原样传递、只读语义。
 */
@DisplayName("duckdbreader 集成测试")
public class DuckdbReaderIntegrationTest {

    @TempDir
    Path tempDir;

    private String jdbcUrl(String fileName) {
        return "jdbc:duckdb:" + tempDir.resolve(fileName).toAbsolutePath();
    }

    private void exec(String url, String... sqls) throws Exception {
        try (Connection c = DriverManager.getConnection(url);
             Statement s = c.createStatement()) {
            for (String sql : sqls) {
                s.execute(sql);
            }
        }
    }

    private List<Record> readWithPluginTask(Configuration conf) {
        DuckdbCommonReader.Job job = new DuckdbCommonReader.Job(DataBaseType.DuckDB);
        job.init(conf);
        List<Configuration> slices = job.split(conf, 1);
        List<Record> rows = new ArrayList<Record>();
        for (Configuration slice : slices) {
            DuckdbCommonReader.Task task = new DuckdbCommonReader.Task(DataBaseType.DuckDB, 0, 0);
            task.init(slice);
            CollectingRecordSender sender = new CollectingRecordSender();
            task.startRead(slice, sender, TestCollectors.noDirty(), 1000);
            rows.addAll(sender.getRecords());
            task.post(slice);
            task.destroy(slice);
        }
        return rows;
    }

    @Test
    @DisplayName("table 模式读取：基本类型往返一致")
    public void readBasicTypes() throws Exception {
        String url = jdbcUrl("basic.duckdb");
        exec(url, "CREATE TABLE t(id BIGINT PRIMARY KEY, name VARCHAR, amt DOUBLE, flag BOOLEAN, ts TIMESTAMP)",
                "INSERT INTO t VALUES (1,'alice',95.5,true,'2026-01-02 03:04:05'),(2,'bob',-3.25,false,'2026-01-03 04:05:06')");

        Configuration conf = RdbmsConfigBuilder.reader()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).table("t")
                .columns("id", "name", "amt", "flag", "ts")
                .build();
        List<Record> rows = RdbmsTestHarness.read(DataBaseType.DuckDB, conf);
        assertEquals(2, rows.size());
        assertEquals(1L, rows.get(0).getColumn(0).asLong());
        assertEquals("alice", rows.get(0).getColumn(1).asString());
        assertEquals(95.5, rows.get(0).getColumn(2).asDouble(), 1e-9);
        assertEquals(Boolean.TRUE, rows.get(0).getColumn(3).asBoolean());
        // DateColumn.asString 按 DataX 默认时区 GMT+8 格式化，期望值按同一时区构造，
        // 不依赖 CI 机器时区（GitHub runner 是 UTC）
        String expectedTs = org.apache.commons.lang3.time.DateFormatUtils.format(
                java.sql.Timestamp.valueOf("2026-01-02 03:04:05"),
                "yyyy-MM-dd HH:mm:ss", java.util.TimeZone.getTimeZone("GMT+8"));
        assertEquals(expectedTs, rows.get(0).getColumn(4).asString());
    }

    @Test
    @DisplayName("splitPk 整型切分：并集不重不漏（含负数）")
    public void splitPkCoversAllRows() throws Exception {
        String url = jdbcUrl("split.duckdb");
        exec(url, "CREATE TABLE t(id BIGINT, v VARCHAR)",
                "INSERT INTO t SELECT i, 'v'||i FROM range(-10, 100) tbl(i)");

        Configuration conf = RdbmsConfigBuilder.reader()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).table("t").columns("id", "v").splitPk("id")
                .fetchSize(1000)
                .build();
        List<Record> rows = RdbmsTestHarness.read(DataBaseType.DuckDB, conf, 3, 1000);
        Set<Long> actual = new HashSet<Long>();
        for (Record r : rows) {
            assertTrue(actual.add(r.getColumn(0).asLong()), "splitPk 切分出现重复行");
        }
        assertEquals(110, actual.size());
        assertTrue(actual.contains(-10L) && actual.contains(99L));
    }

    @Test
    @DisplayName("table 模式复合类型：LIST/STRUCT/JSON 投影为标准 JSON 字符串")
    public void compositeTypesProjectedAsJson() throws Exception {
        String url = jdbcUrl("complex.duckdb");
        exec(url, "CREATE TABLE t(id BIGINT, l INTEGER[], st STRUCT(x INT, y VARCHAR), j JSON)",
                "INSERT INTO t VALUES (1, [1,2,3], {'x':1,'y':'foo'}, '{\"k\":1}')");

        Configuration conf = RdbmsConfigBuilder.reader()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).table("t").columns("id", "l", "st", "j")
                .build();
        List<Record> rows = readWithPluginTask(conf);
        assertEquals(1, rows.size());
        assertEquals("[1,2,3]", rows.get(0).getColumn(1).asString());
        assertEquals("{\"x\":1,\"y\":\"foo\"}", rows.get(0).getColumn(2).asString());
        assertEquals("{\"k\":1}", rows.get(0).getColumn(3).asString());
    }

    @Test
    @DisplayName("复合类型 NULL 值：投影后仍为 NULL")
    public void compositeNulls() throws Exception {
        String url = jdbcUrl("complexnull.duckdb");
        exec(url, "CREATE TABLE t(id BIGINT, l INTEGER[], st STRUCT(x INT), j JSON)",
                "INSERT INTO t VALUES (1, NULL, NULL, NULL)");
        Configuration conf = RdbmsConfigBuilder.reader()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).table("t").columns("id", "l", "st", "j")
                .build();
        List<Record> rows = readWithPluginTask(conf);
        assertEquals(1, rows.size());
        for (int i = 1; i <= 3; i++) {
            assertEquals(null, rows.get(0).getColumn(i).getRawData());
        }
    }

    @Test
    @DisplayName("splitPk 与复合类型投影共存：切分后 JSON 仍正确")
    public void splitPkWithCompositeProjection() throws Exception {
        String url = jdbcUrl("splitcomplex.duckdb");
        exec(url, "CREATE TABLE t(id BIGINT, l INTEGER[])",
                "INSERT INTO t SELECT i, [i, i+1] FROM range(0, 20) tbl(i)");
        Configuration conf = RdbmsConfigBuilder.reader()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).table("t").columns("id", "l").splitPk("id")
                .fetchSize(1000)
                .build();
        // 投影改写后走框架切分（adviceNumber>1 触发 splitPk 路径）
        DuckdbCommonReader.Job job = new DuckdbCommonReader.Job(DataBaseType.DuckDB);
        job.init(conf);
        List<Configuration> slices = job.split(conf, 3);
        Set<Long> seen = new HashSet<Long>();
        for (Configuration slice : slices) {
            DuckdbCommonReader.Task task = new DuckdbCommonReader.Task(DataBaseType.DuckDB, 0, 0);
            task.init(slice);
            CollectingRecordSender sender = new CollectingRecordSender();
            task.startRead(slice, sender, TestCollectors.noDirty(), 1000);
            for (Record r : sender.getRecords()) {
                long id = r.getColumn(0).asLong();
                assertTrue(seen.add(id), "重复行 " + id);
                assertEquals("[" + id + "," + (id + 1) + "]", r.getColumn(1).asString());
            }
        }
        assertEquals(20, seen.size());
    }

    @Test
    @DisplayName("querySql 模式：复合列按驱动原生文本传递（不改写用户 SQL）")
    public void querySqlPassthrough() throws Exception {
        String url = jdbcUrl("query.duckdb");
        exec(url, "CREATE TABLE t(id BIGINT, st STRUCT(x INT))",
                "INSERT INTO t VALUES (1, {'x':1})");
        Configuration conf = RdbmsConfigBuilder.reader()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).querySql("SELECT id, st FROM t")
                .build();
        List<Record> rows = readWithPluginTask(conf);
        assertEquals(1, rows.size());
        // STRUCT 原生文本（非 JSON），文档引导用户自行 to_json
        assertEquals("{'x': 1}", rows.get(0).getColumn(1).asString());

        Configuration jsonConf = RdbmsConfigBuilder.reader()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).querySql("SELECT id, to_json(st)::VARCHAR FROM t")
                .build();
        assertEquals("{\"x\":1}", readWithPluginTask(jsonConf).get(0).getColumn(1).asString());
    }

    @Test
    @DisplayName("HUGEINT/UUID/TIMESTAMPTZ 按字符串传递保精度/时区")
    public void extendedScalars() throws Exception {
        String url = jdbcUrl("scalars.duckdb");
        exec(url, "CREATE TABLE t(h HUGEINT, uid UUID, tz TIMESTAMPTZ)",
                "INSERT INTO t VALUES (170141183460469231731687303715884105727, "
                        + "'123e4567-e89b-12d3-a456-426614174000', '2026-01-02 03:04:05+08')");
        Configuration conf = RdbmsConfigBuilder.reader()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).table("t").columns("h", "uid", "tz")
                .build();
        List<Record> rows = readWithPluginTask(conf);
        assertEquals(1, rows.size());
        assertEquals("170141183460469231731687303715884105727", rows.get(0).getColumn(0).asString());
        assertEquals("123e4567-e89b-12d3-a456-426614174000", rows.get(0).getColumn(1).asString());
        // TIMESTAMPTZ 字符串保留瞬时；驱动 getString 按 JVM 时区渲染偏移
        // （GMT+8 机器显 +08，UTC 机器显 Z），断言解析后的瞬时而非字面偏移
        java.time.OffsetDateTime parsed = java.time.OffsetDateTime.parse(rows.get(0).getColumn(2).asString());
        assertEquals(java.time.OffsetDateTime.parse("2026-01-02T03:04:05+08:00").toInstant(), parsed.toInstant());
    }

    @Test
    @DisplayName("reader URL 只读：文件不存在报错；只读连接拒绝写入（分号属性语法）")
    public void readerUrlIsReadOnly() throws Exception {
        String missing = jdbcUrl("missing.duckdb");
        String readerUrl = DataBaseType.DuckDB.appendJDBCSuffixForReader(missing);
        assertTrue(readerUrl.contains(";duckdb.read_only=true"), readerUrl);
        assertThrows(java.sql.SQLException.class, () -> DriverManager.getConnection(readerUrl));

        String url = jdbcUrl("ro.duckdb");
        exec(url, "CREATE TABLE t(x INT)");
        try (Connection c = DriverManager.getConnection(DataBaseType.DuckDB.appendJDBCSuffixForReader(url));
             Statement s = c.createStatement()) {
            java.sql.SQLException e = assertThrows(java.sql.SQLException.class,
                    () -> s.execute("INSERT INTO t VALUES (1)"));
            assertTrue(e.getMessage().contains("read-only"), e.getMessage());
        }
    }
}