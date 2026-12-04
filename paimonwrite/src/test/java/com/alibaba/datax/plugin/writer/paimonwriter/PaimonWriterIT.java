package com.alibaba.datax.plugin.writer.paimonwriter;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.TableScan;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.testcontainers.containers.MySQLContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Paimon writer 的集成测试：
 * MySQL 容器作为数据源，Paimon 仓库落在临时目录（file catalog），
 * 写完再通过 Paimon 自己的读接口把数据读回来断言。
 */
public class PaimonWriterIT {

    private static final String DB = "paimon";
    private static final String TABLE = "user_info";

    private static MySQLContainer<?> mysql;

    @Rule
    public TemporaryFolder warehouseFolder = new TemporaryFolder();

    @BeforeClass
    public static void startMySQL() throws Exception {
        mysql = new MySQLContainer<>("mysql:8.0")
                .withDatabaseName("source")
                .withUsername("datax")
                .withPassword("datax");
        mysql.start();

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

    @AfterClass
    public static void stopMySQL() {
        if (mysql != null) {
            mysql.stop();
        }
    }

    @Test
    public void testOverwriteReplacesTable() throws Exception {
        String warehouse = warehouseFolder.newFolder("warehouse-overwrite").getAbsolutePath();
        String config = baseConfig(warehouse, "batch_insert", true);

        runJob(config);
        runJob(config);

        // 整表覆盖：两次写入后仍然是 3 行
        assertEquals(3, readAll(warehouse).size());
    }

    @Test
    public void testOverwriteRejectsMultipleChannels() throws Exception {
        String warehouse = warehouseFolder.newFolder("warehouse-overwrite-channel").getAbsolutePath();
        PaimonWriter.Job job = new PaimonWriter.Job();
        job.setPluginJobConf(Configuration.from(baseConfig(warehouse, "batch_insert", true)));
        job.init();
        try {
            job.split(2);
            fail("overwrite + channel>1 应该直接报错");
        } catch (DataXException expected) {
            assertTrue(expected.getMessage().contains("overwrite"));
        }
    }

    @Test
    public void testBatchInsertToFileCatalog() throws Exception {
        String warehouse = warehouseFolder.newFolder("warehouse-batch").getAbsolutePath();

        runJob(baseConfig(warehouse, "batch_insert"));
        List<GenericRow> rows = readAll(warehouse);
        assertEquals(3, rows.size());

        Map<Long, String> names = new LinkedHashMap<>();
        for (GenericRow row : rows) {
            names.put(row.getLong(0), row.getString(1).toString());
        }
        assertEquals("alice", names.get(1L));
        assertEquals("bob", names.get(2L));
        assertEquals("cindy", names.get(3L));
    }

    @Test
    public void testPrimaryKeyUpsertWithStreamInsert() throws Exception {
        String warehouse = warehouseFolder.newFolder("warehouse-stream").getAbsolutePath();
        String config = baseConfig(warehouse, "stream_insert");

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

    // ---------------------------------------------------------------------

    private static String baseConfig(String warehouse, String writeOption) {
        return baseConfig(warehouse, writeOption, false);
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
                Record record = new DefaultRecord();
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
        return DriverManager.getConnection(mysql.getJdbcUrl() + "?useSSL=false&allowPublicKeyRetrieval=true",
                mysql.getUsername(), mysql.getPassword());
    }
}