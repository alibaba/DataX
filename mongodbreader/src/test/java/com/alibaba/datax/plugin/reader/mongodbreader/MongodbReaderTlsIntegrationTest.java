package com.alibaba.datax.plugin.reader.mongodbreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientOptions;
import com.mongodb.MongoCredential;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.bson.types.ObjectId;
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
 * MongoDB Reader 的 TLS 集成测试：用 Testcontainers 拉起一个只接受 TLS 连接的 mongod，
 * 覆盖 PR #418 引入的 sslMode 三种取值（two-way / client-authentication / no-authentication），
 * 以及缺少证书库、sslMode 取值非法等错误分支。
 *
 * <p>证书夹具见 {@code test-resources/mongo-tls}（reader/writer 共用）。</p>
 *
 * <p>本机没有 Docker（或未暴露 DOCKER_HOST）时由
 * {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("MongoDB Reader TLS 集成测试")
public class MongodbReaderTlsIntegrationTest {

    private static final String DATABASE = "datax_it_tls";
    private static final String COLLECTION = "it_mongo_reader_tls";
    private static final String COLUMNS = "[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"seq\",\"type\":\"int\"}]";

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

        MongoCollection<Document> collection = database.getCollection(COLLECTION);
        collection.insertMany(Arrays.asList(
                new Document("_id", new ObjectId()).append("name", "alpha").append("seq", 1),
                new Document("_id", new ObjectId()).append("name", "beta").append("seq", 2)));
    }

    @AfterAll
    public static void tearDownDatabase() {
        if (mongoClient == null) {
            return;
        }
        if (MONGO.isRunning()) {
            database.getCollection(COLLECTION).drop();
            database.drop();
        }
        mongoClient.close();
    }

    @Test
    @DisplayName("sslMode=two-way：客户端证书与服务端证书双向校验后能正常读取")
    public void testTwoWaySslRead() {
        List<Record> records = read(sslConfig(MongoUtilSslMode.TWO_WAY));
        assertEquals(2, records.size(), "两种文档都应被读取出来");
        assertEquals("alpha", records.get(0).getColumn(0).asString());
        assertEquals(1L, records.get(0).getColumn(1).asLong().longValue());
        assertEquals("beta", records.get(1).getColumn(0).asString());
    }

    @Test
    @DisplayName("sslMode=client-authentication：只提供客户端证书（不校验服务端）也能连通")
    public void testClientAuthenticationSslRead() {
        List<Record> records = read(sslConfig(MongoUtilSslMode.CLIENT_AUTHENTICATION));
        assertEquals(2, records.size(), "服务端校验客户端证书后应能正常返回数据");
    }

    @Test
    @DisplayName("sslMode=no-authentication：客户端不提供证书也能建立 TLS 连接")
    public void testNoAuthenticationSslRead() {
        List<Record> records = read(sslConfig(MongoUtilSslMode.NO_AUTHENTICATION));
        assertEquals(2, records.size(), "不校验证书时应能正常返回数据");
    }

    @Test
    @DisplayName("Job.split 在 TLS 连接下按 _id 切分，各分片读取结果不重不漏")
    public void testSplitOverSsl() {
        Configuration jobConf = Configuration.from(buildJobJson(sslConfig(MongoUtilSslMode.TWO_WAY)));

        MongoDBReader.Job job = new MongoDBReader.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        List<Configuration> slices;
        try {
            slices = job.split(2);
        } finally {
            job.destroy();
        }

        assertNotNull(slices);
        assertTrue(slices.size() >= 1, "至少应切分出一个分片");
        List<Record> records = readSlices(slices);
        assertEquals(2, records.size(), "所有分片读取的文档总数应等于集合总数");
    }

    @Test
    @DisplayName("sslMode=two-way 未提供 keyStorePath 时报参数错误，而不是回退成明文连接")
    public void testTwoWayWithoutKeyStoreFails() {
        Configuration conf = Configuration.from(buildJobJson(
                "\"sslMode\":\"two-way\",\"trustStorePath\":\"" + escape(MongoTlsFixtures.fixturePath("ca.jks")) + "\","
                        + "\"trustStorePwd\":\"" + MongoTlsFixtures.STORE_PASSWORD + "\""));

        DataXException error = assertThrows(DataXException.class, () -> newJobAndInit(conf));
        assertTrue(error.getMessage().contains("keyStorePath"),
                "错误信息应指出缺少 keyStorePath，实际为: " + error.getMessage());
    }

    @Test
    @DisplayName("sslMode 取值非法时报参数错误，而不是静默走明文连接")
    public void testIllegalSslModeFails() {
        Configuration conf = Configuration.from(buildJobJson("\"sslMode\":\"mutual-tls\""));

        DataXException error = assertThrows(DataXException.class, () -> newJobAndInit(conf));
        assertTrue(error.getMessage().contains("mutual-tls"),
                "错误信息应包含非法的 sslMode 取值，实际为: " + error.getMessage());
    }

    // ------------------------------------------------------------------
    // 插件驱动
    // ------------------------------------------------------------------

    private enum MongoUtilSslMode {
        TWO_WAY("\"sslMode\":\"two-way\""),
        CLIENT_AUTHENTICATION("\"sslMode\":\"client-authentication\""),
        NO_AUTHENTICATION("\"sslMode\":\"no-authentication\"");

        private final String json;

        MongoUtilSslMode(String json) {
            this.json = json;
        }
    }

    /**
     * 按 sslMode 生成带证书路径的配置片段。
     * two-way 需要 trustStore + keyStore，其它两种只需要 keyStore（no-authentication 都不需要）。
     */
    private static String sslConfig(MongoUtilSslMode mode) {
        StringBuilder json = new StringBuilder(mode.json);
        if (mode == MongoUtilSslMode.TWO_WAY) {
            json.append(",\"trustStorePath\":\"").append(escape(MongoTlsFixtures.fixturePath("ca.jks"))).append("\"")
                    .append(",\"trustStorePwd\":\"").append(MongoTlsFixtures.STORE_PASSWORD).append("\"");
        }
        if (mode != MongoUtilSslMode.NO_AUTHENTICATION) {
            json.append(",\"keyStorePath\":\"").append(escape(MongoTlsFixtures.fixturePath("client.jks"))).append("\"")
                    .append(",\"keyStorePwd\":\"").append(MongoTlsFixtures.STORE_PASSWORD).append("\"");
        }
        return json.toString();
    }

    private static List<Record> read(String extraConfig) {
        Configuration jobConf = Configuration.from(buildJobJson(extraConfig));

        MongoDBReader.Job job = new MongoDBReader.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        List<Configuration> slices;
        try {
            slices = job.split(1);
        } finally {
            job.destroy();
        }
        return readSlices(slices);
    }

    private static void newJobAndInit(Configuration jobConf) {
        MongoDBReader.Job job = new MongoDBReader.Job();
        job.setPluginJobConf(jobConf);
        try {
            job.init();
        } finally {
            job.destroy();
        }
    }

    private static List<Record> readSlices(List<Configuration> slices) {
        List<Record> records = new ArrayList<Record>();
        for (Configuration slice : slices) {
            MongoDBReader.Task task = new MongoDBReader.Task();
            task.setPluginJobConf(slice);
            task.setTaskPluginCollector(new NoDirtyRecordCollector());
            task.init();

            CollectingRecordSender sender = new CollectingRecordSender();
            task.startRead(sender);
            records.addAll(sender.getRecords());

            task.destroy();
        }
        return records;
    }

    /**
     * 唯一必填项是 address，其余通过 extraConfig 拼接（sslMode 与证书路径等）。
     */
    private static String buildJobJson(String extraConfig) {
        return "{"
                + "\"address\":[\"" + MONGO.getHost() + ":" + MONGO.getMappedPort(27017) + "\"],"
                + "\"database\":\"" + DATABASE + "\","
                + "\"collectionName\":\"" + COLLECTION + "\","
                + "\"column\":" + COLUMNS + ","
                + extraConfig
                + "}";
    }

    /** 路径里的反斜杠需要转义，避免 Windows 下的 JSON 解析失败。 */
    private static String escape(String value) {
        return value.replace("\\", "\\\\");
    }

    /**
     * 测试侧 TLS 客户端：信任测试 CA，用于准备与回查数据。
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
                Collections.<MongoCredential>emptyList(),
                options);
    }

    /**
     * 严格收集器：任何一条记录被判为脏数据都立即失败，避免"读取失败但测试通过"。
     */
    private static final class NoDirtyRecordCollector extends TaskPluginCollector {
        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
            throw new AssertionError("读取出现脏数据: " + dirtyRecord + " | " + errorMessage, t);
        }

        @Override
        public void collectMessage(String key, String value) {
            // 集成测试不关心自定义消息
        }
    }

    /**
     * 仅用于在测试内收集 Reader 产出的 Record，不依赖 datax-core 的默认实现。
     */
    private static final class CollectingRecordSender implements RecordSender {

        private final List<Record> records = new ArrayList<Record>();

        @Override
        public Record createRecord() {
            return new TestRecord();
        }

        @Override
        public void sendToWriter(Record record) {
            records.add(record);
        }

        @Override
        public void flush() {
            // 测试中无需缓冲
        }

        @Override
        public void terminate() {
            // 测试中无需终止通知
        }

        @Override
        public void shutdown() {
            // 测试中无需关闭资源
        }

        private List<Record> getRecords() {
            return records;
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