package com.alibaba.datax.plugin.writer.paimonwriter;

import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.util.Configuration;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.TableScan;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import com.alibaba.datax.testsupport.containers.DataxContainers;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.nio.file.Files;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Paimon writer 的集成测试：
 * MySQL 容器作为数据源，Paimon 仓库落在临时目录（file catalog），
 * 写完再通过 Paimon 自己的读接口把数据读回来断言。
 */
@Testcontainers(disabledWithoutDocker = true)
public class PaimonWriterIntegrationTest {

    private static final String DB = "paimon";
    private static final String TABLE = "user_info";

    /**
     * mysql_native_password 与本模块 8.0.28 驱动兼容；connect() 直接用 getJdbcUrl()
     * （已含 serverTimezone=UTC 等参数），写入与读回同会话时区，TIMESTAMP 往返不受影响。
     */
    @Container
    private static final MySQLContainer<?> MYSQL = DataxContainers.mysql("source", "datax", "datax");

    @TempDir
    java.nio.file.Path tempDir;

    @BeforeAll
    static void initSourceData() throws Exception {
        try (Connection connection = connect();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS user_info");
            statement.execute("CREATE TABLE user_info ("
                    + "id BIGINT PRIMARY KEY,"
                    + "name VARCHAR(64),"
                    + "score DOUBLE,"
                    + "active TINYINT,"
                    + "created_at TIMESTAMP NULL"
                    + ")");
            statement.execute("INSERT INTO user_info VALUES "
                    + "(1,'alice',95.5,1,'2024-03-01 10:00:00'),"
                    + "(2,'bob',88.0,0,'2024-03-02 11:30:00'),"
                    + "(3,'cindy',61.5,1,NULL)");
        }
    }

    @Test
    public void testBatchInsertToFileCatalog() throws Exception {
        String warehouse = newWarehouse("warehouse-batch");

        runJob(baseConfig(warehouse, "batch_insert", false));
        List<GenericRow> rows = readAll(warehouse);
        assertEquals(3, rows.size());

        Map<Long, String> names = new LinkedHashMap<>();
        for (GenericRow row : rows) {
            names.put(row.getLong(0), row.getString(1).toString());
            assertNotNull(row.getString(1));
        }
        assertEquals("alice", names.get(1L));
        assertEquals("bob", names.get(2L));
        assertEquals("cindy", names.get(3L));
    }

    @Test
    public void testPrimaryKeyUpsertWithStreamInsert() throws Exception {
        String warehouse = newWarehouse("warehouse-stream");
        String config = baseConfig(warehouse, "stream_insert", false);

        runJob(config);

        // 同一主键再写一次，stream_insert 走 upsert 语义，不应该产生第二行
        try (Connection connection = connect();
             Statement statement = connection.createStatement()) {
            statement.execute("UPDATE user_info SET name='alice-v2', score=99.0 WHERE id=1");
        }
        runJob(config);

        List<GenericRow> rows = readAll(warehouse);
        assertEquals(3, rows.size());
        for (GenericRow row : rows) {
            if (row.getLong(0) == 1L) {
                assertEquals("alice-v2", row.getString(1).toString());
                assertEquals(99.0d, row.getDouble(2), 0.0001d);
            }
        }
    }

    @Test
    public void testOverwriteReplacesTable() throws Exception {
        String warehouse = newWarehouse("warehouse-overwrite");
        String config = baseConfig(warehouse, "batch_insert", true);

        try {
            runJob(config);
            assertEquals(3, readAll(warehouse).size());

            // 换一批不同的主键：append 会得到 6 行，overwrite 应该只保留 4/5/6
            try (Connection connection = connect();
                 Statement statement = connection.createStatement()) {
                statement.execute("DELETE FROM user_info");
                statement.execute("INSERT INTO user_info VALUES "
                        + "(4,'dan',70.0,1,'2024-03-03 09:00:00'),"
                        + "(5,'eve',80.0,0,'2024-03-04 09:30:00'),"
                        + "(6,'frank',90.0,1,'2024-03-05 10:00:00')");
            }
            runJob(config);

            List<GenericRow> rows = readAll(warehouse);
            assertEquals(3, rows.size());
            for (GenericRow row : rows) {
                long id = row.getLong(0);
                assertTrue(id >= 4 && id <= 6, "overwrite 后不应该还残留 id=1~3 的行，实际读到 id=" + id);
            }
        } finally {
            restoreSourceData();
        }
    }

    @Test
    public void testOverwriteRejectsMultipleChannels() throws Exception {
        String warehouse = newWarehouse("warehouse-overwrite-channel");
        PaimonWriter.Job job = new PaimonWriter.Job();
        job.setPluginJobConf(Configuration.from(baseConfig(warehouse, "batch_insert", true)));
        job.init();
        assertThrows(DataXException.class, () -> job.split(2));
    }

    @Test
    public void testOverwriteWithStreamInsertIsRejected() throws Exception {
        String warehouse = newWarehouse("warehouse-overwrite-stream");
        PaimonWriter.Job job = new PaimonWriter.Job();
        job.setPluginJobConf(Configuration.from(baseConfig(warehouse, "stream_insert", true)));
        assertThrows(DataXException.class, job::init);
    }

    @Test
    public void testEmptySourceWithOverwriteDoesNotTruncate() throws Exception {
        String warehouse = newWarehouse("warehouse-overwrite-empty");
        String appendConfig = baseConfig(warehouse, "batch_insert", false);
        String overwriteConfig = baseConfig(warehouse, "batch_insert", true);
        try {
            runJob(appendConfig);
            assertEquals(3, readAll(warehouse).size());

            // 源表清空后再跑 overwrite：必须报错且不清空表
            try (Connection connection = connect();
                 Statement statement = connection.createStatement()) {
                statement.execute("DELETE FROM user_info");
            }
            assertThrows(DataXException.class, () -> runJob(overwriteConfig));
            assertEquals(3, readAll(warehouse).size());
        } finally {
            restoreSourceData();
        }
    }

    @Test
    public void testDynamicBucketRejected() throws Exception {
        String warehouse = newWarehouse("warehouse-dynamic-bucket");
        String config = baseConfig(warehouse, "batch_insert", false)
                .replace("\"bucket\":\"2\"", "\"bucket\":\"-1\"");
        PaimonWriter.Job job = new PaimonWriter.Job();
        job.setPluginJobConf(Configuration.from(config));
        assertThrows(DataXException.class, job::init);
    }

    private static void restoreSourceData() throws Exception {
        try (Connection connection = connect();
             Statement statement = connection.createStatement()) {
            statement.execute("DELETE FROM user_info");
            statement.execute("INSERT INTO user_info VALUES "
                    + "(1,'alice',95.5,1,'2024-03-01 10:00:00'),"
                    + "(2,'bob',88.0,0,'2024-03-02 11:30:00'),"
                    + "(3,'cindy',61.5,1,NULL)");
        }
    }

    // ---------------------------------------------------------------------

    private String newWarehouse(String name) throws Exception {
        java.nio.file.Path path = tempDir.resolve(name);
        Files.createDirectories(path);
        return path.toAbsolutePath().toString();
    }

    private static String baseConfig(String warehouse, String writeOption, boolean overwrite) {
        String columnJson = "["
                + "{\"name\":\"id\",\"type\":\"bigint\"},"
                + "{\"name\":\"name\",\"type\":\"string\"},"
                + "{\"name\":\"score\",\"type\":\"double\"},"
                + "{\"name\":\"active\",\"type\":\"boolean\"},"
                + "{\"name\":\"created_at\",\"type\":\"timestamp\"}"
                + "]";
        return "{"
                + "\"catalogType\":\"file\","
                + "\"catalogPath\":\"" + warehouse + "\","
                + "\"databaseName\":\"" + DB + "\","
                + "\"tableName\":\"" + TABLE + "\","
                + "\"writeOption\":\"" + writeOption + "\","
                + "\"overwrite\":" + overwrite + ","
                + "\"batchSize\":2,"
                + "\"primaryKey\":\"id\","
                + "\"paimonConfig\":{\"bucket\":\"2\",\"file.format\":\"parquet\"},"
                + "\"column\":" + columnJson
                + "}";
    }

    private static void runJob(String configJson) throws Exception {
        Configuration configuration = Configuration.from(configJson);

        PaimonWriter.Job job = new PaimonWriter.Job();
        job.setPluginJobConf(configuration);
        job.init();
        List<Configuration> taskConfigs = job.split(1);
        job.destroy();

        for (Configuration taskConfig : taskConfigs) {
            PaimonWriter.Task task = new PaimonWriter.Task();
            task.setPluginJobConf(taskConfig);
            task.init();
            task.startWrite(new MySQLRecordReceiver());
            task.post();
            task.destroy();
        }
    }

    private static List<GenericRow> readAll(String warehouse) throws Exception {
        try (Catalog catalog = CatalogFactory.createCatalog(
                CatalogContext.create(new Path(warehouse)))) {
            Table table = catalog.getTable(Identifier.create(DB, TABLE));
            List<GenericRow> rows = new ArrayList<>();
            TableScan scan = table.newReadBuilder().newScan();
            TableRead read = table.newReadBuilder().newRead();
            try (RecordReader<InternalRow> reader = read.createReader(scan.plan())) {
                // reader 会复用行对象，逐字段拷贝出来
                reader.forEachRemaining(row -> rows.add(GenericRow.of(
                        row.getLong(0), row.getString(1), row.getDouble(2),
                        row.getBoolean(3), row.getTimestamp(4, 3))));
            }
            return rows;
        }
    }

    private static final class MySQLRecordReceiver implements RecordReceiver {
        private final ResultSet resultSet;
        private final Statement statement;
        private final Connection connection;

        private MySQLRecordReceiver() throws Exception {
            this.connection = connect();
            this.statement = connection.createStatement();
            this.resultSet = statement.executeQuery(
                    "SELECT id, name, score, active, created_at FROM user_info ORDER BY id");
        }

        @Override
        public Record getFromReader() {
            try {
                if (!resultSet.next()) {
                    return null;
                }
                Record record = TestRecords.record();
                record.addColumn(new LongColumn(resultSet.getLong("id")));
                record.addColumn(new StringColumn(resultSet.getString("name")));
                record.addColumn(new DoubleColumn(resultSet.getDouble("score")));
                record.addColumn(new BoolColumn(resultSet.getInt("active") == 1));
                Timestamp createdAt = resultSet.getTimestamp("created_at");
                record.addColumn(createdAt == null ? new StringColumn(null)
                        : new DateColumn(new java.util.Date(createdAt.getTime())));
                return record;
            } catch (Exception e) {
                throw new IllegalStateException("读取 MySQL 源数据失败", e);
            }
        }

        @Override
        public void shutdown() {
            try {
                resultSet.close();
                statement.close();
                connection.close();
            } catch (Exception ignored) {
                // ignore
            }
        }
    }

    private static Connection connect() throws Exception {
        return DriverManager.getConnection(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
    }
}