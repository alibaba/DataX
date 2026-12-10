package com.alibaba.datax.plugin.writer.sqlitewriter;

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
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * sqlitewriter 集成测试：文件型数据库零容器，@TempDir 建库。
 * 覆盖 insert/replace、preSql 建表、batchSize、SQLITE_BUSY 锁冲突重试与多 task 并发写。
 */
@DisplayName("sqlitewriter 集成测试")
public class SqliteWriterIntegrationTest {

    @TempDir
    Path tempDir;

    private String jdbcUrl(String fileName) {
        return "jdbc:sqlite:" + tempDir.resolve(fileName).toAbsolutePath();
    }

    private String writerUrl(String fileName) {
        return DataBaseType.SQLite.appendJDBCSuffixForWriter(jdbcUrl(fileName));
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

    @Test
    @DisplayName("insert 写入 + preSql 建表（issue #230 路径）")
    public void insertWithPreSqlCreateTable() throws Exception {
        String url = writerUrl("insert.db");
        Configuration conf = writerConf(url, "t")
                .columns("id", "name", "score")
                .preSql("CREATE TABLE IF NOT EXISTS t(id INTEGER PRIMARY KEY, name TEXT, score REAL)")
                .build();
        List<Record> rows = java.util.Arrays.asList(
                TestRecords.row(1L, "alice", 95.5), TestRecords.row(2L, "bob", 60.0));
        RdbmsTestHarness.write(DataBaseType.SQLite, conf, rows);
        try (Connection c = DriverManager.getConnection(url)) {
            JdbcAssertions.assertRows(c, "SELECT id,name,score FROM t ORDER BY id",
                    new String[]{"1", "alice", "95.5"},
                    new String[]{"2", "bob", "60.0"});
        }
    }

    @Test
    @DisplayName("writeMode=replace：REPLACE INTO 按主键覆盖")
    public void replaceMode() throws Exception {
        String url = writerUrl("replace.db");
        exec(url, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
                "INSERT INTO t VALUES (1,'old')");
        Configuration conf = writerConf(url, "t").columns("id", "v")
                .writeMode("replace").build();
        RdbmsTestHarness.write(DataBaseType.SQLite, conf,
                java.util.Arrays.asList(TestRecords.row(1L, "new"), TestRecords.row(2L, "added")));
        try (Connection c = DriverManager.getConnection(url)) {
            JdbcAssertions.assertRows(c, "SELECT id,v FROM t ORDER BY id",
                    new String[]{"1", "new"},
                    new String[]{"2", "added"});
        }
    }

    @Test
    @DisplayName("batchSize=1 与大批量：行数一致")
    public void batchSizes() throws Exception {
        String url = writerUrl("batch.db");
        exec(url, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
        java.util.List<Record> rows = new java.util.ArrayList<Record>();
        for (long i = 0; i < 500; i++) {
            rows.add(TestRecords.row(i, "v" + i));
        }
        Configuration conf = writerConf(url, "t").columns("id", "v").batchSize(37).build();
        RdbmsTestHarness.write(DataBaseType.SQLite, conf, rows);
        try (Connection c = DriverManager.getConnection(url)) {
            JdbcAssertions.assertRows(c, "SELECT COUNT(*) FROM t", new String[]{"500"});
        }
    }

    @Test
    @DisplayName("日期列 TEXT 落库：外部工具可读（非 epoch 毫秒）")
    public void dateWrittenAsText() throws Exception {
        String url = writerUrl("date.db");
        exec(url, "CREATE TABLE t(id INTEGER PRIMARY KEY, d DATE, ts TIMESTAMP)");
        Configuration conf = writerConf(url, "t").columns("id", "d", "ts").build();
        RdbmsTestHarness.write(DataBaseType.SQLite, conf, java.util.Arrays.asList(
                TestRecords.row(1L, java.sql.Date.valueOf("2026-01-02"),
                        java.sql.Timestamp.valueOf("2026-01-02 03:04:05"))));
        try (Connection c = DriverManager.getConnection(jdbcUrl("date.db"))) {
            JdbcAssertions.assertRows(c, "SELECT typeof(d), d, ts FROM t",
                    new String[]{"text", "2026-01-02 00:00:00", "2026-01-02 03:04:05"});
        }
    }

    @Test
    @DisplayName("锁冲突判定：SQLITE_BUSY/LOCKED 识别为可恢复，约束冲突不受影响")
    public void lockConflictClassification() {
        assertTrue(SqliteCommonWriter.Task.isLockConflict(new SQLException("busy", null, 5)));
        assertTrue(SqliteCommonWriter.Task.isLockConflict(new SQLException("locked", null, 6)));
        assertFalse(SqliteCommonWriter.Task.isLockConflict(new SQLException("constraint", null, 19)));
        // cause 链传递
        SQLException wrapped = new SQLException("wrapper", null, 0);
        wrapped.initCause(new SQLException("busy", null, 5));
        assertTrue(SqliteCommonWriter.Task.isLockConflict(wrapped));
        // nextException 链传递
        SQLException outer = new SQLException("outer", null, 0);
        outer.setNextException(new SQLException("busy", null, 5));
        assertTrue(SqliteCommonWriter.Task.isLockConflict(outer));
    }

    @Test
    @DisplayName("持锁竞争下写入：busy_timeout 等待成功，不产生脏数据")
    public void writeWaitsForLockHolder() throws Exception {
        String url = writerUrl("busy.db");
        exec(url, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
        // 另一连接持写事务 1.5 秒后提交；writer 连接 busy_timeout=60000 应等待成功
        try (Connection holder = DriverManager.getConnection(url)) {
            holder.setAutoCommit(false);
            holder.createStatement().execute("INSERT INTO t VALUES (100,'holder')");
            final CountDownLatch committed = new CountDownLatch(1);
            Thread t = new Thread(() -> {
                try {
                    Thread.sleep(1500);
                    holder.commit();
                } catch (Exception ignore) {
                } finally {
                    committed.countDown();
                }
            });
            t.start();

            Configuration conf = writerConf(url, "t").columns("id", "v").build();
            RdbmsTestHarness.write(DataBaseType.SQLite, conf,
                    java.util.Arrays.asList(TestRecords.row(1L, "waited")));
            assertTrue(committed.await(10, TimeUnit.SECONDS));
        }
        try (Connection c = DriverManager.getConnection(url)) {
            JdbcAssertions.assertRows(c, "SELECT COUNT(*) FROM t", new String[]{"2"});
        }
    }

    @Test
    @DisplayName("多 task 并发写同一文件：全部成功且不重不漏")
    public void concurrentTasksWriteSameFile() throws Exception {
        String url = writerUrl("concurrent.db");
        exec(url, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");

        Configuration jobConf = writerConf(url, "t").columns("id", "v").batchSize(10).build();
        CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(DataBaseType.SQLite);
        job.init(jobConf);
        job.prepare(jobConf);
        List<Configuration> slices = job.split(jobConf, 4);
        assertEquals(4, slices.size());

        final AtomicReference<Throwable> failure = new AtomicReference<Throwable>();
        List<Thread> threads = new java.util.ArrayList<Thread>();
        final CountDownLatch start = new CountDownLatch(1);
        for (int i = 0; i < slices.size(); i++) {
            final Configuration slice = slices.get(i);
            final int base = i * 100;
            Thread t = new Thread(() -> {
                try {
                    start.await();
                    java.util.List<Record> rows = new java.util.ArrayList<Record>();
                    for (int k = 0; k < 50; k++) {
                        rows.add(TestRecords.row((long) (base + k), "v" + (base + k)));
                    }
                    SqliteCommonWriter.Task task = new SqliteCommonWriter.Task(DataBaseType.SQLite);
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
    @DisplayName("重试耗尽的锁冲突：抛异常终止而不是记脏数据")
    public void lockConflictExhaustedThrows() throws Exception {
        String url = jdbcUrl("exhaust.db");
        exec(url, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
        // busy_timeout=1 让语句立刻 BUSY；writeRetryTimes=1 快速耗尽
        String urlFastFail = url + "?busy_timeout=1&date_class=TEXT";
        try (Connection holder = DriverManager.getConnection(url)) {
            holder.setAutoCommit(false);
            holder.createStatement().execute("INSERT INTO t VALUES (100,'hold')");

            Configuration conf = writerConf(urlFastFail, "t").columns("id", "v")
                    .set("writeRetryTimes", 1).set("writeRetryIntervalMs", 10L)
                    .build();
            CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(DataBaseType.SQLite);
            job.init(conf);
            job.prepare(conf);
            Configuration slice = job.split(conf, 1).get(0);
            SqliteCommonWriter.Task task = new SqliteCommonWriter.Task(DataBaseType.SQLite);
            task.init(slice);
            task.prepare(slice);
            TestCollectors.Counting counting = TestCollectors.counting();
            try {
                assertThrows(Exception.class, () ->
                        task.startWrite(TestRecords.receiver(TestRecords.row(1L, "x")), slice, counting));
            } finally {
                task.post(slice);
                task.destroy(slice);
                holder.rollback();
            }
            assertEquals(0, counting.getDirtyCount(), "锁冲突不得记为脏数据");
        }
    }
}