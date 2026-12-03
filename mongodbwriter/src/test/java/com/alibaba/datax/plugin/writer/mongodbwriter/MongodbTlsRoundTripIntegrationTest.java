package com.alibaba.datax.plugin.writer.mongodbwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.reader.mongodbreader.MongoDBReader;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientOptions;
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
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MongoDB 读写的端到端 TLS 集成测试：在同一个只接受 TLS 的 mongod 上，
 * 先用 {@code mongodbreader} 的 Job/Task 读出源集合，再把读出的 Record 交给
 * {@code mongodbwriter} 的 Job/Task 写进目标集合，最后回查目标集合校验数据一致。
 *
 * <p>与 {@code MongodbReaderTlsIntegrationTest} / {@code MongodbWriterTlsIntegrationTest}
 * 的分工：那两个类分别只验证"读"与"写"，本类验证两者串起来在同一条 TLS 链路上仍然正确，
 * 覆盖真实作业里 reader 的列类型映射结果能否被 writer 原样落库。</p>
 *
 * <p>证书夹具见 {@code test-resources/mongo-tls}（reader/writer 共用）。</p>
 *
 * <p>本机没有 Docker（或未暴露 DOCKER_HOST）时由
 * {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("MongoDB TLS 读写端到端集成测试")
public class MongodbTlsRoundTripIntegrationTest {

    private static final String DATABASE = "datax_it_tls_roundtrip";

    private static final String SOURCE = "it_mongo_tls_rt_source";
    private static final String TARGET_TWO_WAY = "it_mongo_tls_rt_two_way";
    private static final String TARGET_CLIENT_AUTH = "it_mongo_tls_rt_client_auth";

    /**
     * reader 与 writer 共用同一份列配置：name 是 string、seq 是 int。
     * reader 把 mongo 的 int32 映射成 LongColumn，writer 的 {@code type=int}
     * 再解析回 int32，正好验证两侧类型处理是闭合的。
     */
    private static final String COLUMNS = "["
            + "{\"name\":\"name\",\"type\":\"string\"},"
            + "{\"name\":\"seq\",\"type\":\"int\"}"
            + "]";

    private static final int SOURCE_DOC_COUNT = 5;

    @Container
    private static final GenericContainer<?> MONGO = MongoTlsFixtures.newTlsContainer();

    /** 测试侧 TLS 客户端，只用于准备源数据与回查目标数据。 */
    private static MongoClient mongoClient;

    private static MongoDatabase database;

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        mongoClient = newSslClient();
        database = mongoClient.getDatabase(DATABASE);
        database.drop();

        List<Document> sourceDocs = new ArrayList<Document>();
        for (int i = 1; i <= SOURCE_DOC_COUNT; i++) {
            sourceDocs.add(new Document("_id", new ObjectId()).append("name", "doc-" + i).append("seq", i));
        }
        database.getCollection(SOURCE).insertMany(sourceDocs);
    }

    @AfterAll
    public static void tearDownDatabase() {
        if (mongoClient == null) {
            return;
        }
        if (MONGO.isRunning()) {
            for (String collection : Arrays.asList(SOURCE, TARGET_TWO_WAY, TARGET_CLIENT_AUTH)) {
                database.getCollection(collection).drop();
            }
            database.drop();
        }
        mongoClient.close();
    }

    @Test
    @DisplayName("sslMode=two-way：TLS 下 reader 读出的数据经 writer 写入另一集合，内容与源集合一致")
    public void testTwoWaySslReadThenWrite() {
        String extraConfig = sslConfig(SslMode.TWO_WAY);
        roundTrip(TARGET_TWO_WAY, extraConfig);
    }

    @Test
    @DisplayName("sslMode=client-authentication：仅客户端证书时读写链路同样可用")
    public void testClientAuthenticationSslReadThenWrite() {
        String extraConfig = sslConfig(SslMode.CLIENT_AUTHENTICATION);
        roundTrip(TARGET_CLIENT_AUTH, extraConfig);
    }

    // ------------------------------------------------------------------
    // 读写链路
    // ------------------------------------------------------------------

    /**
     * 完整跑一遍 reader Job(init/split) → reader Task(init/startRead)
     * → writer Job(init/prepare/split) → writer Task(init/prepare/startWrite) 的链路。
     */
    private static void roundTrip(String targetCollection, String extraConfig) {
        List<Record> records = readFromSource(extraConfig);
        assertEquals(SOURCE_DOC_COUNT, records.size(),
                "reader 在 TLS 下应读出源集合全部文档，实际: " + records.size());

        writeToTarget(targetCollection, extraConfig, records);

        MongoCollection<Document> target = database.getCollection(targetCollection);
        assertEquals(SOURCE_DOC_COUNT, target.count(), "writer 应把读到的文档全部写入目标集合");

        Set<String> names = new HashSet<String>();
        for (Document doc : target.find()) {
            names.add(doc.getString("name"));
            assertNotNull(doc.get("seq"), "seq 字段不应丢失: " + doc.toJson());
            assertTrue(doc.get("seq") instanceof Integer,
                    "writer 的 type=int 应把 seq 落库为 int32，实际为: " + doc.get("seq").getClass());
        }
        for (int i = 1; i <= SOURCE_DOC_COUNT; i++) {
            assertTrue(names.contains("doc-" + i),
                    "目标集合应包含 doc-" + i + "，实际为: " + names);
        }
        assertEquals(SOURCE_DOC_COUNT, names.size(), "目标集合不应出现重复的 name");
    }

    /**
     * 走 reader 的 Job(init/split) 与 Task(init/startRead)，把 Record 收集到内存。
     */
    private static List<Record> readFromSource(String extraConfig) {
        Configuration jobConf = Configuration.from(readerJobJson(extraConfig));

        MongoDBReader.Job job = new MongoDBReader.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        List<Configuration> slices;
        try {
            slices = job.split(1);
        } finally {
            job.destroy();
        }
        assertNotNull(slices, "reader split 结果不应为 null");

        List<Record> records = new ArrayList<Record>();
        for (Configuration slice : slices) {
            MongoDBReader.Task task = new MongoDBReader.Task();
            task.setPluginJobConf(slice);
            task.setTaskPluginCollector(new NoDirtyRecordCollector());
            task.init();
            try {
                CollectingRecordSender sender = new CollectingRecordSender();
                task.startRead(sender);
                records.addAll(sender.getRecords());
            } finally {
                task.destroy();
            }
        }
        return records;
    }

    /**
     * 走 writer 的 Job(init/prepare/split) 与 Task(init/prepare/startWrite)，
     * 把上一步读出的 Record 原样写入目标集合。
     */
    private static void writeToTarget(String targetCollection, String extraConfig, List<Record> records) {
        Configuration jobConf = Configuration.from(writerJobJson(targetCollection, extraConfig));

        MongoDBWriter.Job job = new MongoDBWriter.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        job.prepare();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单集合写入应只切分出一个 Task");

        MongoDBWriter.Task task = new MongoDBWriter.Task();
        task.setPluginJobConf(slices.get(0));
        task.setTaskPluginCollector(new NoDirtyRecordCollector());
        task.init();
        task.prepare();
        try {
            task.startWrite(new ListRecordReceiver(records));
        } finally {
            task.destroy();
        }

        job.post();
        job.destroy();
    }

    // ------------------------------------------------------------------
    // 配置
    // ------------------------------------------------------------------

    private enum SslMode {
        TWO_WAY("\"sslMode\":\"two-way\""),
        CLIENT_AUTHENTICATION("\"sslMode\":\"client-authentication\"");

        private final String json;

        SslMode(String json) {
            this.json = json;
        }
    }

    /** two-way 需要 trustStore + keyStore，client-authentication 只需要 keyStore。 */
    private static String sslConfig(SslMode mode) {
        StringBuilder json = new StringBuilder(mode.json);
        if (mode == SslMode.TWO_WAY) {
            json.append(",\"trustStorePath\":\"").append(escape(MongoTlsFixtures.fixturePath("ca.jks"))).append("\"")
                    .append(",\"trustStorePwd\":\"").append(MongoTlsFixtures.STORE_PASSWORD).append("\"");
        }
        json.append(",\"keyStorePath\":\"").append(escape(MongoTlsFixtures.fixturePath("client.jks"))).append("\"")
                .append(",\"keyStorePwd\":\"").append(MongoTlsFixtures.STORE_PASSWORD).append("\"");
        return json.toString();
    }

    private static String readerJobJson(String extraConfig) {
        return "{"
                + "\"address\":[\"" + address() + "\"],"
                + "\"database\":\"" + DATABASE + "\","
                + "\"collectionName\":\"" + SOURCE + "\","
                + "\"column\":" + COLUMNS + ","
                + extraConfig
                + "}";
    }

    private static String writerJobJson(String targetCollection, String extraConfig) {
        return "{"
                + "\"address\":[\"" + address() + "\"],"
                + "\"dbName\":\"" + DATABASE + "\","
                + "\"collectionName\":\"" + targetCollection + "\","
                + "\"column\":" + COLUMNS + ","
                + extraConfig
                + "}";
    }

    private static String address() {
        return MONGO.getHost() + ":" + MONGO.getMappedPort(27017);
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
                Collections.<com.mongodb.MongoCredential>emptyList(),
                options);
    }

    // ------------------------------------------------------------------
    // 插件接口的最小实现
    // ------------------------------------------------------------------

    /**
     * 严格收集器：任何一条记录被判为脏数据都立即失败，避免"读写失败但测试通过"。
     */
    private static final class NoDirtyRecordCollector extends TaskPluginCollector {
        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
            throw new AssertionError("TLS 读写链路上出现脏数据: " + dirtyRecord + " | " + errorMessage, t);
        }

        @Override
        public void collectMessage(String key, String value) {
            // 集成测试不关心自定义消息
        }
    }

    /**
     * 收集 reader 产出的 Record，供后续交给 writer。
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
     * 按顺序把 reader 读出的 Record 供给 writer，耗尽后返回 null 结束写入。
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