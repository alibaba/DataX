package com.alibaba.datax.plugin.writer.mongodbwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientOptions;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.FileInputStream;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MongoDB Writer 的 TLS 集成测试：用 Testcontainers 拉起一个只接受 TLS 连接的 mongod，
 * 覆盖 PR #418 引入的 sslMode 三种取值，并验证 Job.init（切分阶段）与 Task.init（写入阶段）
 * 都会按同一份 SSL 配置建连——PR 原实现只改了 Task，Job 侧仍然走明文连接。
 *
 * <p>证书夹具见 {@code test-resources/mongo-tls}（reader/writer 共用）。</p>
 *
 * <p>本机没有 Docker（或未暴露 DOCKER_HOST）时由
 * {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("MongoDB Writer TLS 集成测试")
public class MongodbWriterTlsIntegrationTest {

    private static final String DATABASE = "datax_it_tls_writer";
    private static final String COLLECTION_TWO_WAY = "it_mongo_writer_tls_two_way";
    private static final String COLLECTION_CLIENT_AUTH = "it_mongo_writer_tls_client_auth";
    private static final String COLLECTION_NO_AUTH = "it_mongo_writer_tls_no_auth";

    private static final String COLUMNS = "[{\"name\":\"name\",\"type\":\"string\"},"
            + "{\"name\":\"seq\",\"type\":\"int\"},"
            + "{\"name\":\"score\",\"type\":\"double\"}]";

    @Container
    private static final GenericContainer<?> MONGO = MongoTlsFixtures.newTlsContainer();

    /** 测试侧驱动（走 TLS），只用于准备数据与回查。 */
    private static MongoClient mongoClient;

    private static MongoDatabase database;

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        mongoClient = newSslClient();
        database = mongoClient.getDatabase(DATABASE);
        database.drop();
    }

    @AfterAll
    public static void tearDownDatabase() {
        if (mongoClient == null) {
            return;
        }
        if (MONGO.isRunning()) {
            database.getCollection(COLLECTION_TWO_WAY).drop();
            database.getCollection(COLLECTION_CLIENT_AUTH).drop();
            database.getCollection(COLLECTION_NO_AUTH).drop();
            database.drop();
        }
        mongoClient.close();
    }

    @Test
    @DisplayName("sslMode=two-way：双向校验下 Job 与 Task 都能建连，数据正确写入")
    public void testTwoWaySslWrite() {
        writeAndAssert(COLLECTION_TWO_WAY, sslConfig(SslMode.TWO_WAY), 1L, "two-way");
    }

    @Test
    @DisplayName("sslMode=client-authentication：只提供客户端证书也能正常写入")
    public void testClientAuthenticationSslWrite() {
        writeAndAssert(COLLECTION_CLIENT_AUTH, sslConfig(SslMode.CLIENT_AUTHENTICATION), 2L, "client-auth");
    }

    @Test
    @DisplayName("sslMode=no-authentication：不提供证书也能正常写入")
    public void testNoAuthenticationSslWrite() {
        writeAndAssert(COLLECTION_NO_AUTH, sslConfig(SslMode.NO_AUTHENTICATION), 3L, "no-auth");
    }

    @Test
    @DisplayName("sslMode=two-way 未提供 trustStorePath 时报参数错误，而不是回退成明文连接")
    public void testTwoWayWithoutTrustStoreFails() {
        Configuration jobConf = Configuration.from(buildJobJson(COLLECTION_TWO_WAY,
                "\"sslMode\":\"two-way\","
                        + "\"keyStorePath\":\"" + escape(MongoTlsFixtures.fixturePath("client.jks")) + "\","
                        + "\"keyStorePwd\":\"" + MongoTlsFixtures.STORE_PASSWORD + "\""));

        DataXException error = assertThrows(DataXException.class, () -> newJobAndInit(jobConf));
        assertTrue(error.getMessage().contains("trustStorePath"),
                "错误信息应指出缺少 trustStorePath，实际为: " + error.getMessage());
    }

    @Test
    @DisplayName("sslMode 取值非法时报参数错误，而不是静默走明文连接")
    public void testIllegalSslModeFails() {
        Configuration jobConf = Configuration.from(buildJobJson(COLLECTION_TWO_WAY, "\"sslMode\":\"mutual-tls\""));

        DataXException error = assertThrows(DataXException.class, () -> newJobAndInit(jobConf));
        assertTrue(error.getMessage().contains("mutual-tls"),
                "错误信息应包含非法的 sslMode 取值，实际为: " + error.getMessage());
    }

    // ------------------------------------------------------------------
    // 内部工具
    // ------------------------------------------------------------------

    private enum SslMode {
        TWO_WAY("\"sslMode\":\"two-way\""),
        CLIENT_AUTHENTICATION("\"sslMode\":\"client-authentication\""),
        NO_AUTHENTICATION("\"sslMode\":\"no-authentication\"");

        private final String json;

        SslMode(String json) {
            this.json = json;
        }
    }

    private static String sslConfig(SslMode mode) {
        StringBuilder json = new StringBuilder(mode.json);
        if (mode == SslMode.TWO_WAY) {
            json.append(",\"trustStorePath\":\"").append(escape(MongoTlsFixtures.fixturePath("ca.jks"))).append("\"")
                    .append(",\"trustStorePwd\":\"").append(MongoTlsFixtures.STORE_PASSWORD).append("\"");
        }
        if (mode != SslMode.NO_AUTHENTICATION) {
            json.append(",\"keyStorePath\":\"").append(escape(MongoTlsFixtures.fixturePath("client.jks"))).append("\"")
                    .append(",\"keyStorePwd\":\"").append(MongoTlsFixtures.STORE_PASSWORD).append("\"");
        }
        return json.toString();
    }

    /**
     * 走完整的 Job(init/split) + Task(init/prepare/startWrite/destroy) 路径写入一条数据并回查。
     */
    private static void writeAndAssert(String collectionName, String extraConfig, long seq, String expectedName) {
        Configuration jobConf = Configuration.from(buildJobJson(collectionName, extraConfig));

        MongoDBWriter.Job job = new MongoDBWriter.Job();
        job.setPluginJobConf(jobConf);
        // Job.init 会建立 SSL 连接；原 PR 只改了 Task，这一行如果仍旧走明文会直接抛连接异常
        job.init();
        job.prepare();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单集合写入应只切分出一个 Task");

        MongoDBWriter.Task task = new MongoDBWriter.Task();
        task.setPluginJobConf(slices.get(0));
        task.setTaskPluginCollector(new NoDirtyRecordCollector());
        task.init();
        task.prepare();
        task.startWrite(new ListRecordReceiver(Collections.singletonList(
                record(new Object[]{new StringColumn(expectedName), new LongColumn(seq), new DoubleColumn(seq * 1.5d)}))));
        task.destroy();

        job.post();
        job.destroy();

        MongoCollection<Document> collection = database.getCollection(collectionName);
        assertEquals(1L, collection.count(), "一条 record 应通过 TLS 写入一条文档");
        Document doc = collection.find().first();
        assertNotNull(doc, "写入后应能回查到文档");
        assertEquals(expectedName, doc.getString("name"));
        assertEquals(Integer.valueOf((int) seq), doc.get("seq"));
        assertEquals(seq * 1.5d, ((Number) doc.get("score")).doubleValue(), 0.0001d);
    }

    private static void newJobAndInit(Configuration jobConf) {
        MongoDBWriter.Job job = new MongoDBWriter.Job();
        job.setPluginJobConf(jobConf);
        try {
            job.init();
        } finally {
            job.destroy();
        }
    }

    private static String buildJobJson(String collectionName, String extraConfig) {
        return "{"
                + "\"address\":[\"" + MONGO.getHost() + ":" + MONGO.getMappedPort(27017) + "\"],"
                + "\"dbName\":\"" + DATABASE + "\","
                + "\"collectionName\":\"" + collectionName + "\","
                + "\"column\":" + COLUMNS + ","
                + extraConfig
                + "}";
    }

    /** 路径里的反斜杠需要转义，避免 Windows 下的 JSON 解析失败。 */
    private static String escape(String value) {
        return value.replace("\\", "\\\\");
    }

    private static Record record(Object[] columns) {
        Record record = new TestRecord();
        for (Object column : columns) {
            record.addColumn((Column) column);
        }
        return record;
    }

    /**
     * 测试侧 TLS 客户端：信任测试 CA，用于回查数据。
     */
    private static MongoClient newSslClient() throws Exception {
        KeyStore trustStore = KeyStore.getInstance("JKS");
        FileInputStream in = new FileInputStream(MongoTlsFixtures.fixturePath("ca.jks"));
        try {
            trustStore.load(in, MongoTlsFixtures.STORE_PASSWORD.toCharArray());
        } finally {
            in.close();
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(trustStore);
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(null, tmf.getTrustManagers(), null);

        MongoClientOptions options = MongoClientOptions.builder()
                .sslEnabled(true)
                .socketFactory(sslContext.getSocketFactory())
                .sslInvalidHostNameAllowed(true)
                .build();
        return new MongoClient(
                Collections.singletonList(new ServerAddress(MONGO.getHost(), MONGO.getMappedPort(27017))),
                Collections.<com.mongodb.MongoCredential>emptyList(),
                options);
    }

    /**
     * 严格收集器：任何一条记录被判为脏数据都立即失败，避免"写入失败但测试通过"。
     */
    private static final class NoDirtyRecordCollector extends TaskPluginCollector {
        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
            throw new AssertionError("写入出现脏数据: " + dirtyRecord + " | " + errorMessage, t);
        }

        @Override
        public void collectMessage(String key, String value) {
            // 集成测试不关心自定义消息
        }
    }

    /**
     * 按顺序向 Writer 提供内存中的 Record，耗尽后返回 null 以结束写入。
     */
    private static final class ListRecordReceiver implements RecordReceiver {

        private final List<Record> records;
        private int index;

        private ListRecordReceiver(List<Record> records) {
            this.records = records;
        }

        @Override
        public Record getFromReader() {
            if (index >= records.size()) {
                return null;
            }
            return records.get(index++);
        }

        @Override
        public void shutdown() {
            // 测试中无需关闭资源
        }
    }

    /**
     * 最小化的 Record 实现，避免为集成测试引入 datax-core 依赖。
     */
    private static final class TestRecord implements Record {

        private final List<Column> columns = new ArrayList<Column>();
        private java.util.Map<String, String> meta;

        @Override
        public void addColumn(Column column) {
            columns.add(column);
        }

        @Override
        public void setColumn(int i, Column column) {
            while (columns.size() <= i) {
                columns.add(null);
            }
            columns.set(i, column);
        }

        @Override
        public Column getColumn(int i) {
            if (i < 0 || i >= columns.size()) {
                return null;
            }
            return columns.get(i);
        }

        @Override
        public String toString() {
            return columns.toString();
        }

        @Override
        public int getColumnNumber() {
            return columns.size();
        }

        @Override
        public int getByteSize() {
            int byteSize = 0;
            for (Column column : columns) {
                if (column != null) {
                    byteSize += column.getByteSize();
                }
            }
            return byteSize;
        }

        @Override
        public int getMemorySize() {
            return getByteSize();
        }

        @Override
        public void setMeta(java.util.Map<String, String> meta) {
            this.meta = meta;
        }

        @Override
        public java.util.Map<String, String> getMeta() {
            return meta;
        }
    }
}