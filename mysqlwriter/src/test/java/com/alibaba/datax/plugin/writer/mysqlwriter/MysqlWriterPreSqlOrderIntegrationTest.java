package com.alibaba.datax.plugin.writer.mysqlwriter;

import com.alibaba.datax.testsupport.containers.DataxContainers;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.testsupport.RdbmsConfigBuilder;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * issue #230 回归：writer 的 preSql 必须先于「表结构校验」执行，
 * 使「用 preSql 建目标表再写入」这一合理用法成立。
 *
 * <p>修复前：{@code CommonRdbmsWriter.Job.init -> doPretreatment -> dealColumnConf}
 * 会先发 {@code select * from <table> where 1=2} 探表，目标表尚未被 preSql 建出 → init 直接失败。
 * 修复后（方案 A）：非 dryRun 时 preSql 在探表之前执行，init 阶段表已存在。
 *
 * <p>这里用 Testcontainers 拉起真实 MySQL，直接驱动 {@link CommonRdbmsWriter.Job}/{@link CommonRdbmsWriter.Task}
 * 代码路径来证明「执行顺序」——比 mock 静态方法更有说服力（plugin-rdbms-util 仅有 mockito-all 1.9.5，无法 mockStatic）。
 * 本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过而非失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("issue #230：preSql 先于表结构校验执行")
public class MysqlWriterPreSqlOrderIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";

    /** 与既有集成测试一致；本机经 TESTCONTAINERS_HUB_IMAGE_NAME_PREFIX 走镜像站。 */
    @Container
    private static final MySQLContainer<?> MYSQL = DataxContainers.mysql(DATABASE, USERNAME, PASSWORD);

    private static final String CREATE_TEMPLATE =
            "CREATE TABLE @table (id BIGINT NOT NULL PRIMARY KEY, name VARCHAR(64) NOT NULL) DEFAULT CHARSET=utf8mb4";

    // ------------------------------------------------------------------
    // 核心回归：单表 + 显式列 + preSql 建表
    // ------------------------------------------------------------------
    @Test
    @DisplayName("单表显式列：preSql 建表后 init 不再因表不存在失败，且数据正确落库")
    public void singleTableExplicitColumnsPreSqlCreatesTable() throws Exception {
        String table = "it_230_single_explicit";
        dropTables(table);

        Configuration conf = buildConf(Arrays.asList(table), Arrays.asList("id", "name"),
                Arrays.asList(CREATE_TEMPLATE), false);

        CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(DataBaseType.MySql);
        // 修复前这一步就抛「表不存在」；修复后 preSql 已先建表。
        job.init(conf);
        assertTrue(tableExists(table), "init 阶段 preSql 应已把目标表建出（探表之前）");

        // preSql 用的是 CREATE TABLE（无 IF NOT EXISTS）：若 prepare/task 再执行一次会报「表已存在」。
        // 整条流水线成功即证明 preSql 恰好执行一次。
        completeWrite(job, conf, 1, Arrays.asList(record(1L, "alice")));

        assertEquals(1, countRows(table));
        assertEquals("alice", queryString(table, "name", 1L));
        dropTables(table);
    }

    // ------------------------------------------------------------------
    // column ["*"]：探表/展开同样必须发生在 preSql 建表之后
    // ------------------------------------------------------------------
    @Test
    @DisplayName("单表 column=[*]：preSql 建表后再展开列，写入成功")
    public void singleTableStarColumnsPreSqlCreatesTable() throws Exception {
        String table = "it_230_single_star";
        dropTables(table);

        Configuration conf = buildConf(Arrays.asList(table), Arrays.asList("*"),
                Arrays.asList(CREATE_TEMPLATE), false);

        CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(DataBaseType.MySql);
        job.init(conf);
        assertTrue(tableExists(table), "init 阶段 preSql 应已建表");

        List<String> expanded = conf.getList("column", String.class);
        assertEquals(Arrays.asList("id", "name"), expanded, "column=[*] 应在建表后展开为真实列");

        completeWrite(job, conf, 1, Arrays.asList(record(2L, "bob")));
        assertEquals(1, countRows(table));
        assertEquals("bob", queryString(table, "name", 2L));
        dropTables(table);
    }

    // ------------------------------------------------------------------
    // 守卫①：dryRun 只读预检绝不执行 preSql
    // ------------------------------------------------------------------
    @Test
    @DisplayName("dryRun：preSql 不被执行（建表 DDL 不落库），表仍不存在")
    public void dryRunDoesNotExecutePreSql() throws Exception {
        String table = "it_230_dryrun";
        dropTables(table);

        Configuration conf = buildConf(Arrays.asList(table), Arrays.asList("id", "name"),
                Arrays.asList(CREATE_TEMPLATE), true);

        CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(DataBaseType.MySql);
        // dryRun 不执行 preSql，表不存在 → 探表校验仍会失败（这是 dryRun 的合理语义）。
        // 关键断言：无论 init 是否抛错，preSql 都没有把表建出来。
        try {
            job.init(conf);
        } catch (Throwable expected) {
            // 表不存在导致的校验失败属预期，忽略
        }
        assertFalse(tableExists(table), "dryRun绝不能执行建表 preSql");
        dropTables(table);
    }

    // ------------------------------------------------------------------
    // 多表：所有表的 preSql 在 job 级执行，逐表建表后写入
    // ------------------------------------------------------------------
    @Test
    @DisplayName("多表：preSql 用 @table 逐表建表，init 后两表均存在并各自写入")
    public void multiTablePreSqlCreatesAllTables() throws Exception {
        String t0 = "it_230_multi_0";
        String t1 = "it_230_multi_1";
        dropTables(t0, t1);

        Configuration conf = buildConf(Arrays.asList(t0, t1), Arrays.asList("id", "name"),
                Arrays.asList(CREATE_TEMPLATE), false);

        CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(DataBaseType.MySql);
        job.init(conf);
        assertTrue(tableExists(t0), "多表 preSql 应在 init 阶段建出第一张表");
        assertTrue(tableExists(t1), "多表 preSql 应在 init 阶段建出第二张表");

        completeWrite(job, conf, 2, Arrays.asList(record(1L, "row")));
        assertEquals(1, countRows(t0));
        assertEquals(1, countRows(t1));
        dropTables(t0, t1);
    }

    // ------------------------------------------------------------------
    // 回归：无 preSql + 表不存在 → 仍在 init 快速失败（行为不变）
    // ------------------------------------------------------------------
    @Test
    @DisplayName("无 preSql 且表不存在：仍在 init 快速失败，不会悄悄建表")
    public void noPreSqlAbsentTableStillFailsFast() throws Exception {
        String table = "it_230_nopresql";
        dropTables(table);

        Configuration conf = buildConf(Arrays.asList(table), Arrays.asList("id", "name"),
                null, false);

        CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(DataBaseType.MySql);
        try {
            job.init(conf);
            fail("无 preSql 且目标表不存在时，init 应探表失败");
        } catch (Throwable expected) {
            // 预期：表不存在
        }
        assertFalse(tableExists(table), "无 preSql 时不应建表");
        dropTables(table);
    }

    // ==================================================================
    // 流水线与工具
    // ==================================================================

    /** init 之后完成 prepare/split/task 写入/post/destroy。每个 slice 写入同一组 records。 */
    private static void completeWrite(CommonRdbmsWriter.Job job, Configuration conf,
                                      int expectedSlices, List<Record> records) {
        job.prepare(conf);
        List<Configuration> slices = job.split(conf, expectedSlices);
        assertEquals(expectedSlices, slices.size(), "切分数应与表数一致");
        for (Configuration slice : slices) {
            CommonRdbmsWriter.Task task = new CommonRdbmsWriter.Task(DataBaseType.MySql);
            task.init(slice);
            task.prepare(slice);
            task.startWrite(TestRecords.receiver(records), slice, TestCollectors.noDirty());
            task.post(slice);
            task.destroy(slice);
        }
        job.post(conf);
        job.destroy(conf);
    }

    private static Configuration buildConf(List<String> tables, List<String> columns,
                                           List<String> preSqls, boolean dryRun) {
        // RdbmsConfigBuilder 经 Configuration.from(Map) 序列化，connection 元素是 JSONObject，
        // toString() 为合法 JSON，满足 simplifyConf 对 conn.toString() 的要求
        RdbmsConfigBuilder builder = RdbmsConfigBuilder.writer()
                .username(USERNAME).password(PASSWORD)
                .jdbcUrl(MYSQL.getJdbcUrl())
                .tables(tables.toArray(new String[0]))
                .columns(columns)
                .batchSize(2)
                .writeMode("insert");
        if (dryRun) {
            builder.set("dryRun", true);
        }
        if (preSqls != null) {
            builder.preSql(preSqls.toArray(new String[0]));
        }
        return builder.build();
    }

    private static Record record(long id, String name) {
        Record r = TestRecords.record();
        r.addColumn(new LongColumn(id));
        r.addColumn(new StringColumn(name));
        return r;
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(MYSQL.getJdbcUrl(), USERNAME, PASSWORD);
    }

    private static void dropTables(String... tables) throws Exception {
        try (Connection c = openConnection(); Statement s = c.createStatement()) {
            for (String t : tables) {
                s.execute("DROP TABLE IF EXISTS " + t);
            }
        }
    }

    private static boolean tableExists(String table) throws Exception {
        try (Connection c = openConnection();
             ResultSet rs = c.createStatement().executeQuery(
                     "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='"
                             + DATABASE + "' AND table_name='" + table + "'")) {
            return rs.next() && rs.getInt(1) > 0;
        }
    }

    private static int countRows(String table) throws Exception {
        try (Connection c = openConnection();
             ResultSet rs = c.createStatement().executeQuery("SELECT COUNT(*) FROM " + table)) {
            return rs.next() ? rs.getInt(1) : -1;
        }
    }

    private static String queryString(String table, String col, long id) throws Exception {
        try (Connection c = openConnection();
             ResultSet rs = c.createStatement().executeQuery(
                     "SELECT " + col + " FROM " + table + " WHERE id=" + id)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

}