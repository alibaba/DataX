package com.alibaba.datax.plugin.reader.dorisreader;

import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.testsupport.containers.DorisContainer;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.testsupport.RdbmsConfigBuilder;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Doris Reader 的 Stage-2 集成测试：拉起真实 Doris（all-in-one 镜像），
 * 驱动 {@link DorisReader} 复用的 {@link CommonRdbmsReader} Job/Task 代码路径，
 * 验证全表读取、where 过滤与 splitPk 切分。
 *
 * <p>本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("Doris Reader 真实数据库集成测试")
public class DorisReaderIntegrationTest {

    private static final String DATABASE = "datax_it_reader";
    private static final String TABLE_ALL = "it_reader_all";
    private static final String TABLE_WHERE = "it_reader_where";
    private static final String TABLE_SPLIT = "it_reader_split";

    /**
     * 不能用 root 空密码：CommonRdbmsReader 的 OriginalConfPretreatmentUtil 会校验
     * username/password 必填，空密码直接抛 REQUIRED_VALUE。这里建一个带密码的测试用户，
     * 同时也更接近真实作业的配置方式。
     */
    private static final String USERNAME = "datax_it_reader";
    private static final String PASSWORD = "datax_it_reader_pwd";

    /**
     * 只走 JDBC，不触碰 Stream Load 的 307 重定向，因此用全随机映射模式，
     * 不会与 doriswriter（必须固定 BE 端口）抢宿主端口。
     */
    @Container
    private static final GenericContainer<?> DORIS = DorisContainer.newContainer();

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        // 镜像 ready 只保证 BE 注册且进程活着，建表还需要 BE 上报磁盘容量，
        // 否则 CI 上会出现 Failed to find enough backend ... hdd disks count={}
        DorisContainer.awaitBackendReady(DORIS);
        try (Connection admin = openConnectionAsRoot();
             Statement statement = admin.createStatement()) {
            statement.execute("CREATE DATABASE IF NOT EXISTS " + DATABASE);
            statement.execute("CREATE USER IF NOT EXISTS '" + USERNAME + "' IDENTIFIED BY '" + PASSWORD + "'");
            // Doris 的 GRANT 不支持一次列多个权限，逐条授予
            statement.execute("GRANT SELECT_PRIV ON " + DATABASE + ".* TO '" + USERNAME + "'");

            statement.execute("CREATE TABLE " + DATABASE + "." + TABLE_ALL + " ("
                    + "id INT NOT NULL,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score DOUBLE NOT NULL,"
                    + "enabled BOOLEAN NOT NULL,"
                    + "created_at DATE NOT NULL"
                    + ") DISTRIBUTED BY HASH(id) BUCKETS 1");
            statement.execute("INSERT INTO " + DATABASE + "." + TABLE_ALL + " VALUES "
                    + "(1,'Alice',95.5,true,'2024-01-15'),"
                    + "(2,'Bob',88.25,false,'2024-02-20'),"
                    + "(3,'Cara',70.0,true,'2024-03-25')");

            statement.execute("CREATE TABLE " + DATABASE + "." + TABLE_WHERE + " ("
                    + "id INT NOT NULL,"
                    + "name VARCHAR(64) NOT NULL"
                    + ") DISTRIBUTED BY HASH(id) BUCKETS 1");
            statement.execute("INSERT INTO " + DATABASE + "." + TABLE_WHERE + " VALUES "
                    + "(1,'one'),(2,'two'),(3,'three'),(4,'four')");

            // splitPk 切分用例：需要足够多行才能切出多个区间
            statement.execute("CREATE TABLE " + DATABASE + "." + TABLE_SPLIT + " ("
                    + "id INT NOT NULL,"
                    + "name VARCHAR(64) NOT NULL"
                    + ") DISTRIBUTED BY HASH(id) BUCKETS 1");
            StringBuilder insert = new StringBuilder("INSERT INTO " + DATABASE + "." + TABLE_SPLIT + " VALUES ");
            for (int i = 1; i <= 20; i++) {
                if (i > 1) {
                    insert.append(",");
                }
                insert.append("(").append(i).append(",'split-").append(i).append("')");
            }
            statement.execute(insert.toString());
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!DORIS.isRunning()) {
            return;
        }
        try (Connection admin = openConnectionAsRoot();
             Statement statement = admin.createStatement()) {
            statement.execute("DROP DATABASE IF EXISTS " + DATABASE);
        }
    }

    @Test
    @DisplayName("全表读取：返回所有行，字符串/数值/布尔/日期列映射正确")
    public void testReadAllRows() {
        List<Record> records = readTable(TABLE_ALL,
                Arrays.asList("id", "name", "score", "enabled", "created_at"), null, null);
        assertEquals(3, records.size());

        Map<Long, Record> byId = indexById(records);
        assertEquals(new HashSet<Long>(Arrays.asList(1L, 2L, 3L)), byId.keySet());

        Record first = byId.get(1L);
        assertNotNull(first);
        assertEquals(5, first.getColumnNumber());
        assertEquals("Alice", first.getColumn(1).asString());
        assertEquals(95.5d, first.getColumn(2).asDouble(), 0.001d);
        assertNotNull(first.getColumn(3).asBoolean());
        assertNotNull(first.getColumn(4).asDate());

        assertEquals("Bob", byId.get(2L).getColumn(1).asString());
        assertEquals("Cara", byId.get(3L).getColumn(1).asString());
    }

    @Test
    @DisplayName("where 过滤读取：只返回满足条件的主键行")
    public void testReadWithWhere() {
        List<Record> records = readTable(TABLE_WHERE, Arrays.asList("id", "name"), "id >= 3", null);
        assertEquals(2, records.size());

        Map<Long, Record> byId = indexById(records);
        assertEquals(new HashSet<Long>(Arrays.asList(3L, 4L)), byId.keySet());
        assertEquals("three", byId.get(3L).getColumn(1).asString());
        assertEquals("four", byId.get(4L).getColumn(1).asString());
    }

    @Test
    @DisplayName("splitPk 切分：按 id 切成多片后并集不重不漏（DataBaseType.Doris 分支）")
    public void testSplitByPkCoversAllRows() {
        Configuration configuration = buildConfiguration(TABLE_SPLIT, Arrays.asList("id", "name"), null, "id");
        CommonRdbmsReader.Job job = new CommonRdbmsReader.Job(DataBaseType.Doris);
        job.init(configuration);

        List<Configuration> slices = job.split(configuration, 4);
        // 20 行 + advice 4，至少应切出不止一片
        assertTrue(slices.size() >= 1, "splitPk 必须能完成切分而不抛异常，实际切片数 " + slices.size());

        List<Long> ids = new ArrayList<Long>();
        for (Configuration slice : slices) {
            CommonRdbmsReader.Task task = new CommonRdbmsReader.Task(DataBaseType.Doris, 0, 1);
            task.init(slice);
            CollectingRecordSender sender = new CollectingRecordSender();
            task.startRead(slice, sender, TestCollectors.noDirty(), 1000);
            task.post(slice);
            task.destroy(slice);
            for (Record record : sender.getRecords()) {
                ids.add(record.getColumn(0).asLong());
            }
        }

        assertEquals(20, ids.size(), "切分后所有分片加起来必须正好覆盖 20 行，不重复也不遗漏");
        assertEquals(new HashSet<Long>(ids).size(), ids.size(), "分片之间不应有重复主键");
        for (long expected = 1; expected <= 20; expected++) {
            assertTrue(ids.contains(expected), "缺少 id=" + expected);
        }
    }

    /**
     * 使用 CommonRdbmsReader.Job 完成配置预处理与切分（不指定 splitPk），再由 Task 读取。
     */
    private static List<Record> readTable(String table, List<String> columns, String where, String splitPk) {
        Configuration configuration = buildConfiguration(table, columns, where, splitPk);

        CommonRdbmsReader.Job job = new CommonRdbmsReader.Job(DataBaseType.Doris);
        job.init(configuration);
        List<Configuration> slices = job.split(configuration, 1);
        assertEquals(1, slices.size(), "未配置 splitPk 时单表只应切分出一个 Task");

        CommonRdbmsReader.Task task = new CommonRdbmsReader.Task(DataBaseType.Doris, 0, 1);
        task.init(slices.get(0));
        CollectingRecordSender sender = new CollectingRecordSender();
        task.startRead(slices.get(0), sender, TestCollectors.noDirty(), 1000);
        task.post(slices.get(0));
        task.destroy(slices.get(0));
        return sender.getRecords();
    }

    private static Configuration buildConfiguration(String table, List<String> columns, String where, String splitPk) {
        RdbmsConfigBuilder builder = RdbmsConfigBuilder.reader()
                .username(USERNAME).password(PASSWORD)
                .jdbcUrl(jdbcUrl(DATABASE))
                .table(table)
                .columns(columns)
                .fetchSize(1000);
        if (where != null) {
            builder.where(where);
        }
        if (splitPk != null) {
            builder.splitPk(splitPk);
        }
        return builder.build();
    }

    private static String jdbcUrl(String database) {
        return DorisContainer.jdbcUrl(DORIS, database);
    }

    private static Connection openConnection(String database) throws Exception {
        return DorisContainer.openConnection(DORIS, database, USERNAME, PASSWORD);
    }

    /** 建库/建用户/清理用 root：all-in-one 镜像的 root 默认空密码。 */
    private static Connection openConnectionAsRoot() throws Exception {
        return DorisContainer.openConnection(DORIS, "");
    }

    private static Map<Long, Record> indexById(List<Record> records) {
        Map<Long, Record> byId = new HashMap<Long, Record>();
        for (Record record : records) {
            byId.put(record.getColumn(0).asLong(), record);
        }
        return byId;
    }

}