package com.alibaba.datax.plugin.writer.mariadbwriter;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.testsupport.RdbmsConfigBuilder;
import com.alibaba.datax.testsupport.containers.DataxContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MariaDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MariaDB Writer 集成测试：Testcontainers 拉起真实 MariaDB 10.11，
 * 走 MariadbWriter 自身的 Job/Task 壳（DriverLoader + DataBaseType.MariaDB +
 * CommonRdbmsWriter），验证 insert 批量落库、update（ON DUPLICATE KEY UPDATE）、
 * BIT(1) 布尔写入与 jdbc:mysql:// 前缀兼容。无 Docker 时自动跳过。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("MariaDB Writer 真实数据库集成测试")
public class MariadbWriterIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String TABLE = "it_mariadb_writer";
    private static final String TABLE_BIT = "it_mariadb_writer_bit";

    @Container
    private static final MariaDBContainer<?> MARIADB = DataxContainers.mariadb(DATABASE);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_BIT);
            statement.execute("CREATE TABLE " + TABLE + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score DOUBLE NOT NULL,"
                    + "enabled TINYINT(1) NOT NULL,"
                    + "created_at DATE NOT NULL"
                    + ") DEFAULT CHARSET=utf8mb4");
            statement.execute("CREATE TABLE " + TABLE_BIT + " ("
                    + "id INT NOT NULL PRIMARY KEY,"
                    + "flag BIT(1) NOT NULL"
                    + ") DEFAULT CHARSET=utf8mb4");
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!MARIADB.isRunning()) {
            return;
        }
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_BIT);
        }
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(MARIADB.getJdbcUrl(),
                DataxContainers.USERNAME, DataxContainers.PASSWORD);
    }

    /** 走插件自身 Job/Task 壳写一个作业（单表 → 单 slice）。 */
    private static void writeViaPlugin(Configuration conf, List<Record> records) {
        MariadbWriter.Job job = new MariadbWriter.Job();
        job.setPluginJobConf(conf);
        job.init();
        job.prepare();
        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单表写入应只切分出一个 Task");
        for (Configuration slice : slices) {
            MariadbWriter.Task task = new MariadbWriter.Task();
            task.setPluginJobConf(slice);
            task.setTaskPluginCollector(TestCollectors.noDirty());
            task.init();
            task.prepare();
            try {
                task.startWrite(TestRecords.receiver(records));
            } finally {
                task.post();
                task.destroy();
            }
        }
        job.post();
        job.destroy();
    }

    private static RdbmsConfigBuilder baseConf() {
        return RdbmsConfigBuilder.writer()
                .username(DataxContainers.USERNAME).password(DataxContainers.PASSWORD)
                .jdbcUrl(MARIADB.getJdbcUrl())
                .table(TABLE)
                .columns("id", "name", "score", "enabled", "created_at");
    }

    @Test
    @DisplayName("批量写入：batchSize=2 分多次提交，preSql(@table) 生效，全部落库")
    public void writeBatchWithPreSql() throws Exception {
        List<Record> records = new ArrayList<Record>();
        for (int i = 1; i <= 5; i++) {
            records.add(TestRecords.typedRow(i, "batch-" + i, i * 10.5d,
                    i % 2 == 1, "2024-04-0" + i));
        }
        // replace 模式：用例间共享目标表，不依赖执行顺序（同 MysqlWriterIntegrationTest 口径）
        writeViaPlugin(baseConf().writeMode("replace").batchSize(2)
                .preSql("DELETE FROM @table").build(), records);

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT COUNT(*) FROM " + TABLE)) {
            assertTrue(rs.next());
            assertEquals(5, rs.getInt(1));
        }
    }

    @Test
    @DisplayName("writeMode=update：生成 ON DUPLICATE KEY UPDATE，冲突行被更新而非替换")
    public void updateModeUsesOnDuplicateKey() throws Exception {
        writeViaPlugin(baseConf().writeMode("replace").build(),
                Arrays.asList(TestRecords.typedRow(1L, "old", 1.0d, true, "2024-01-01")));
        writeViaPlugin(baseConf().writeMode("update").build(),
                Arrays.asList(TestRecords.typedRow(1L, "new", 2.0d, false, "2024-01-02")));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT name, score FROM " + TABLE + " WHERE id = 1")) {
            assertTrue(rs.next());
            assertEquals("new", rs.getString(1));
            assertEquals(2.0d, rs.getDouble(2), 0.001d);
            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("BIT(1) 写入：BoolColumn 按 setBoolean 落库（DataBaseType.MariaDB 分支）")
    public void bitColumnWrittenAsBoolean() throws Exception {
        List<Record> records = Arrays.asList(
                TestRecords.row(1, true),
                TestRecords.row(2, false));
        writeViaPlugin(RdbmsConfigBuilder.writer()
                .username(DataxContainers.USERNAME).password(DataxContainers.PASSWORD)
                .jdbcUrl(MARIADB.getJdbcUrl()).table(TABLE_BIT)
                .columns("id", "flag").writeMode("replace").build(), records);

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, flag+0 FROM " + TABLE_BIT + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(2));
            assertTrue(rs.next());
            assertEquals(0, rs.getInt(2));
            assertFalse(rs.next());
        }
    }

    @Test
    @DisplayName("jdbc:mysql:// 前缀兼容：自动改写后正常写入")
    public void mysqlPrefixIsRewritten() throws Exception {
        String mysqlStyleUrl = MARIADB.getJdbcUrl().replaceFirst("^jdbc:mariadb:", "jdbc:mysql:");
        writeViaPlugin(baseConf().jdbcUrl(mysqlStyleUrl).writeMode("replace").build(),
                Arrays.asList(TestRecords.typedRow(99L, "prefix", 9.9d, true, "2024-06-01")));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT name FROM " + TABLE + " WHERE id = 99")) {
            assertTrue(rs.next());
            assertEquals("prefix", rs.getString(1));
        }
    }

    @Test
    @DisplayName("supportFailOver：replace 支持失败重试，insert 不支持")
    public void failOverOnlyForReplace() {
        MariadbWriter.Task task = new MariadbWriter.Task();
        task.setPluginJobConf(baseConf().writeMode("replace").build());
        assertTrue(task.supportFailOver());
        task.setPluginJobConf(baseConf().writeMode("insert").build());
        assertFalse(task.supportFailOver());
    }
}