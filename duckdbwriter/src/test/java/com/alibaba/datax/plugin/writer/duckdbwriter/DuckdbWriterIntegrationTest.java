package com.alibaba.datax.plugin.writer.duckdbwriter;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.testsupport.JdbcAssertions;
import com.alibaba.datax.plugin.rdbms.testsupport.RdbmsConfigBuilder;
import com.alibaba.datax.plugin.rdbms.testsupport.RdbmsTestHarness;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * duckdbwriter 集成测试：文件型数据库零容器，@TempDir 建库。
 * 覆盖 insert/replace（INSERT OR REPLACE）、复合类型 JSON 写入、MAP 明确报错、多 task 并发写。
 */
@DisplayName("duckdbwriter 集成测试")
public class DuckdbWriterIntegrationTest {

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

    private RdbmsConfigBuilder writerConf(String url, String table) {
        return RdbmsConfigBuilder.writer()
                .username("anonymous").password("anonymous")
                .jdbcUrl(url).table(table);
    }

    private void writeWithPluginTask(Configuration jobConf, List<Record> rows) {
        CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(DataBaseType.DuckDB);
        job.init(jobConf);
        job.prepare(jobConf);
        Configuration slice = job.split(jobConf, 1).get(0);
        DuckdbCommonWriter.Task task = new DuckdbCommonWriter.Task(DataBaseType.DuckDB);
        task.init(slice);
        task.prepare(slice);
        try {
            task.startWrite(TestRecords.receiver(rows), slice, TestCollectors.noDirty());
        } finally {
            task.post(slice);
            task.destroy(slice);
            job.post(jobConf);
            job.destroy(jobConf);
        }
    }

    @Test
    @DisplayName("insert 写入 + preSql 建表")
    public void insertWithPreSqlCreateTable() throws Exception {
        String url = jdbcUrl("insert.duckdb");
        Configuration conf = writerConf(url, "t")
                .columns("id", "name", "score")
                .preSql("CREATE TABLE IF NOT EXISTS t(id BIGINT PRIMARY KEY, name VARCHAR, score DOUBLE)")
                .build();
        RdbmsTestHarness.write(DataBaseType.DuckDB, conf, Arrays.asList(
                TestRecords.row(1L, "alice", 95.5), TestRecords.row(2L, "bob", 60.0)));
        try (Connection c = DriverManager.getConnection(url)) {
            JdbcAssertions.assertRows(c, "SELECT id,name,score FROM t ORDER BY id",
                    new String[]{"1", "alice", "95.5"},
                    new String[]{"2", "bob", "60.0"});
        }
    }

    @Test
    @DisplayName("writeMode=replace：INSERT OR REPLACE 按主键覆盖")
    public void replaceMode() throws Exception {
        String url = jdbcUrl("replace.duckdb");
        exec(url, "CREATE TABLE t(id BIGINT PRIMARY KEY, v VARCHAR)",
                "INSERT INTO t VALUES (1,'old')");
        Configuration conf = writerConf(url, "t").columns("id", "v")
                .writeMode("replace").build();
        RdbmsTestHarness.write(DataBaseType.DuckDB, conf,
                Arrays.asList(TestRecords.row(1L, "new"), TestRecords.row(2L, "added")));
        try (Connection c = DriverManager.getConnection(url)) {
            JdbcAssertions.assertRows(c, "SELECT id,v FROM t ORDER BY id",
                    new String[]{"1", "new"},
                    new String[]{"2", "added"});
        }
    }

    @Test
    @DisplayName("writeMode=replace 无 PK 表：引擎报错透传")
    public void replaceWithoutPkFails() throws Exception {
        String url = jdbcUrl("nopk.duckdb");
        exec(url, "CREATE TABLE t(id BIGINT, v VARCHAR)");
        Configuration conf = writerConf(url, "t").columns("id", "v")
                .writeMode("replace").build();
        Exception e = assertThrows(Exception.class, () ->
                RdbmsTestHarness.write(DataBaseType.DuckDB, conf,
                        Arrays.asList(TestRecords.row(1L, "x"))));
        assertTrue(String.valueOf(e.getMessage()).contains("UNIQUE/PRIMARY KEY")
                        || String.valueOf(e.getCause()).contains("UNIQUE/PRIMARY KEY"),
                "应透传 DuckDB 的约束报错: " + e);
    }

    @Test
    @DisplayName("LIST/STRUCT/JSON 列：JSON 字符串写入并读回")
    public void compositeJsonWrite() throws Exception {
        String url = jdbcUrl("complex.duckdb");
        exec(url, "CREATE TABLE t(id BIGINT PRIMARY KEY, l INTEGER[], st STRUCT(x INT, y VARCHAR), j JSON)");
        Configuration conf = writerConf(url, "t").columns("id", "l", "st", "j").build();
        writeWithPluginTask(conf, Arrays.asList(
                TestRecords.row(1L, "[1,2,3]", "{\"x\":1,\"y\":\"foo\"}", "{\"k\":1}"),
                TestRecords.row(2L, null, null, null)));
        try (Connection c = DriverManager.getConnection(url)) {
            JdbcAssertions.assertRows(c, "SELECT id, to_json(l)::VARCHAR, to_json(st)::VARCHAR, j::VARCHAR FROM t ORDER BY id",
                    new String[]{"1", "[1,2,3]", "{\"x\":1,\"y\":\"foo\"}", "{\"k\":1}"},
                    new String[]{"2", null, null, null});
        }
    }

    @Test
    @DisplayName("HUGEINT 全精度写入")
    public void hugeintPrecision() throws Exception {
        String url = jdbcUrl("hugeint.duckdb");
        exec(url, "CREATE TABLE t(id BIGINT, h HUGEINT)");
        Configuration conf = writerConf(url, "t").columns("id", "h").build();
        writeWithPluginTask(conf, Arrays.asList(
                TestRecords.row(1L, "170141183460469231731687303715884105727")));
        try (Connection c = DriverManager.getConnection(url)) {
            JdbcAssertions.assertRows(c, "SELECT h::VARCHAR FROM t",
                    new String[]{"170141183460469231731687303715884105727"});
        }
    }

    @Test
    @DisplayName("MAP 列：明确报错而不是静默写脏数据")
    public void mapColumnRejected() throws Exception {
        String url = jdbcUrl("map.duckdb");
        exec(url, "CREATE TABLE t(id BIGINT, m MAP(VARCHAR, INT))");
        Configuration conf = writerConf(url, "t").columns("id", "m").build();
        Exception e = assertThrows(Exception.class, () ->
                writeWithPluginTask(conf, Arrays.asList(TestRecords.row(1L, "{\"a\":1}"))));
        String msg = String.valueOf(e.getMessage()) + String.valueOf(e.getCause());
        assertTrue(msg.contains("MAP"), "应明确提示 MAP 不支持: " + msg);
    }

    @Test
    @DisplayName("多 task 并发写同一文件：进程内共享安全")
    public void concurrentTasksWriteSameFile() throws Exception {
        String url = jdbcUrl("concurrent.duckdb");
        exec(url, "CREATE TABLE t(id BIGINT PRIMARY KEY, v VARCHAR)");

        Configuration jobConf = writerConf(url, "t").columns("id", "v").batchSize(10).build();
        CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(DataBaseType.DuckDB);
        job.init(jobConf);
        job.prepare(jobConf);
        List<Configuration> slices = job.split(jobConf, 4);
        assertEquals(4, slices.size());

        final AtomicReference<Throwable> failure = new AtomicReference<Throwable>();
        final CountDownLatch start = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<Thread>();
        for (int i = 0; i < slices.size(); i++) {
            final Configuration slice = slices.get(i);
            final int base = i * 100;
            Thread t = new Thread(() -> {
                try {
                    start.await();
                    List<Record> rows = new ArrayList<Record>();
                    for (int k = 0; k < 50; k++) {
                        rows.add(TestRecords.row((long) (base + k), "v" + (base + k)));
                    }
                    DuckdbCommonWriter.Task task = new DuckdbCommonWriter.Task(DataBaseType.DuckDB);
                    task.init(slice);
                    task.prepare(slice);
                    task.startWrite(TestRecords.receiver(rows), slice, TestCollectors.noDirty());
                    task.post(slice);
                    task.destroy(slice);
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                }
            });
            threads.add(t);
            t.start();
        }
        start.countDown();
        for (Thread t : threads) {
            t.join(60000);
        }
        job.post(jobConf);
        job.destroy(jobConf);
        if (failure.get() != null) {
            throw new AssertionError("并发写入失败", failure.get());
        }
        try (Connection c = DriverManager.getConnection(url)) {
            JdbcAssertions.assertRows(c, "SELECT COUNT(*), COUNT(DISTINCT id) FROM t",
                    new String[]{"200", "200"});
        }
    }

    @Test
    @DisplayName("session 配置生效：SET threads")
    public void sessionConfig() throws Exception {
        String url = jdbcUrl("session.duckdb");
        exec(url, "CREATE TABLE t(id BIGINT)");
        Configuration conf = writerConf(url, "t").columns("id")
                .session("SET threads=2")
                .build();
        RdbmsTestHarness.write(DataBaseType.DuckDB, conf, Arrays.asList(TestRecords.row(1L)));
        try (Connection c = DriverManager.getConnection(url)) {
            JdbcAssertions.assertRows(c, "SELECT COUNT(*) FROM t", new String[]{"1"});
        }
    }
}