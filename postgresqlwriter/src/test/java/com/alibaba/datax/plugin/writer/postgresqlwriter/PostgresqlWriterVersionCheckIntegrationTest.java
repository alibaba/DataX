package com.alibaba.datax.plugin.writer.postgresqlwriter;

import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import com.alibaba.datax.testsupport.containers.DataxContainers;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PostgreSQL 9.5 版本门禁的 Stage-2 集成测试：拉起真实 PostgreSQL 9.4，
 * 验证 writeMode=upsert 在初始化阶段被明确拒绝（不发送不支持的 SQL），
 * 且缺省 insert 路径在低版本服务端上行为不变。
 *
 * 本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("PostgreSQL Writer 低版本(9.4)服务端版本门禁集成测试")
public class PostgresqlWriterVersionCheckIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";

    private static final String TABLE = "it_pg_version_check";

    @Container
    private static final PostgreSQLContainer<?> POSTGRESQL =
            DataxContainers.postgres("postgres:9.4", DATABASE);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("CREATE TABLE " + TABLE + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL)");
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!POSTGRESQL.isRunning()) {
            return;
        }
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
        }
    }

    @Test
    @DisplayName("PG 9.4：writeMode=upsert 在 Job 初始化阶段明确报错，不发送 ON CONFLICT 语句")
    public void upsertRejectedOnPostgres94() throws Exception {
        PostgresqlWriter.Job job = new PostgresqlWriter.Job();
        job.setPluginJobConf(baseConf("\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"],"));

        DataXException e = assertThrows(DataXException.class, job::init);
        assertTrue(e.getMessage().contains("9.5"), "报错应说明需要 9.5 及以上: " + e.getMessage());
        assertTrue(e.getMessage().contains("upsert"), "报错应指出 upsert 模式: " + e.getMessage());

        // 初始化即失败，不应有任何数据写入
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + TABLE)) {
            assertTrue(rs.next());
            assertEquals(0L, rs.getLong(1));
        }
    }

    @Test
    @DisplayName("PG 9.4：缺省 insert 路径不受版本门禁影响，正常写入")
    public void insertStillWorksOnPostgres94() throws Exception {
        PostgresqlWriter.Job job = new PostgresqlWriter.Job();
        job.setPluginJobConf(baseConf(null));
        job.init();
        job.prepare();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size());

        PostgresqlWriter.Task task = new PostgresqlWriter.Task();
        task.setPluginJobConf(slices.get(0));
        task.setTaskPluginCollector(TestCollectors.noDirty());
        task.init();
        task.prepare();

        Record record = TestRecords.record();
        record.addColumn(new LongColumn(1L));
        record.addColumn(new StringColumn("legacy"));
        task.startWrite(TestRecords.receiver(Arrays.asList(record)));
        task.post();
        task.destroy();
        job.post();
        job.destroy();

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT name FROM " + TABLE + " WHERE id = 1")) {
            assertTrue(rs.next());
            assertEquals("legacy", rs.getString(1));
        }
    }

    private static Configuration baseConf(String extra) {
        return Configuration.from("{"
                + "\"username\":\"" + USERNAME + "\","
                + "\"password\":\"" + PASSWORD + "\","
                + (extra == null ? "" : extra)
                + "\"column\":[\"id\",\"name\"],"
                + "\"connection\":[{"
                + "\"jdbcUrl\":\"" + POSTGRESQL.getJdbcUrl() + "\","
                + "\"table\":[\"" + TABLE + "\"]"
                + "}]}");
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(POSTGRESQL.getJdbcUrl(), USERNAME, PASSWORD);
    }

}