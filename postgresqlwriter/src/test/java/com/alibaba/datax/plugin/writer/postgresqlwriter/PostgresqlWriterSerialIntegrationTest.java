package com.alibaba.datax.plugin.writer.postgresqlwriter;

import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.testsupport.containers.DataxContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PostgreSQL Writer 自增列伪类型（serial/bigserial/smallserial）集成测试：
 * pgjdbc 的 getColumnTypeName() 会将自增列返回为 pseudo type 名称，
 * 这些名称不能直接用于 {@code ?::type}，必须映射到底层整型。
 *
 * 本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("PostgreSQL Writer serial 伪类型真实数据库集成测试")
public class PostgresqlWriterSerialIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax123";
    private static final String TABLE = "it_pg_writer_serials";

    @Container
    private static final PostgreSQLContainer<?> POSTGRESQL = DataxContainers.postgres(DATABASE);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("CREATE TABLE " + TABLE + " ("
                    + "small_id SMALLSERIAL NOT NULL PRIMARY KEY,"
                    + "int_id SERIAL NOT NULL,"
                    + "big_id BIGSERIAL NOT NULL"
                    + ")");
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
    @DisplayName("serial/bigserial/smallserial 自增列均可写入（smallserial 映射 int2）")
    public void testWriteSerialTypes() throws Exception {
        Record record = TestRecords.record();
        record.addColumn(new LongColumn(1L));
        record.addColumn(new LongColumn(2L));
        record.addColumn(new LongColumn(3L));

        writeWithPlugin(record);

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT small_id, int_id, big_id FROM " + TABLE)) {
            assertTrue(rs.next(), "写入后应当能查询到一条记录");
            assertEquals(1, rs.getInt("small_id"));
            assertEquals(2, rs.getInt("int_id"));
            assertEquals(3L, rs.getLong("big_id"));
            assertFalse(rs.next(), "只应写入一条记录");
        }
    }

    private static void writeWithPlugin(Record record) {
        Configuration conf = Configuration.from("{"
                + "\"username\":\"" + USERNAME + "\","
                + "\"password\":\"" + PASSWORD + "\","
                + "\"column\":[\"small_id\",\"int_id\",\"big_id\"],"
                + "\"batchSize\":1,"
                + "\"connection\":[{"
                + "\"jdbcUrl\":\"" + POSTGRESQL.getJdbcUrl() + "\","
                + "\"table\":[\"" + TABLE + "\"]"
                + "}]}");

        PostgresqlWriter.Job job = new PostgresqlWriter.Job();
        job.setPluginJobConf(conf);
        job.init();
        job.prepare();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单表写入应当只切分出一个 Task");

        PostgresqlWriter.Task task = new PostgresqlWriter.Task();
        task.setPluginJobConf(slices.get(0));
        // 写入失败会被 CommonRdbmsWriter 当作脏数据吞掉，这里用严格收集器让它直接失败
        task.setTaskPluginCollector(TestCollectors.noDirty());
        task.init();
        task.prepare();
        task.startWrite(TestRecords.receiver(Arrays.asList(record)));
        task.post();
        task.destroy();
        job.post();
        job.destroy();
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(POSTGRESQL.getJdbcUrl(), USERNAME, PASSWORD);
    }
}
