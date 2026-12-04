package com.alibaba.datax.plugin.reader.mongodbreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.mongodb.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MongoDB Reader 的 Stage-2 集成测试：通过 Testcontainers 拉起真实 MongoDB 实例，
 * 直接驱动 MongoDBReader 的 Job（init/split）与 Task（init/startRead）代码路径，
 * 验证类型映射、query 过滤与多分片读取。
 *
 * <p>容器固定使用 mongo:4.4 镜像：插件依赖的 mongo-java-driver 3.2.2 只支持到
 * wire version 4，MongoDB 5.0+ 的 minWireVersion 已提升，老驱动无法握手；
 * mongo:4.4 的 minWireVersion 仍为 0，是能兼容该驱动的最高大版本。</p>
 *
 * <p>本机没有 Docker（或未暴露 DOCKER_HOST）时由
 * {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("MongoDB Reader 真实数据库集成测试")
public class MongodbReaderIntegrationTest {

    private static final String DATABASE = "datax_it";

    /** 每个用例使用独立集合，避免用例之间互相污染。 */
    private static final String COLLECTION_TYPES = "it_mongo_reader_types";
    private static final String COLLECTION_QUERY = "it_mongo_reader_query";
    private static final String COLLECTION_SPLIT = "it_mongo_reader_split";

    /** 2020-03-01T00:00:00Z，用作日期的固定期望值。 */
    private static final long FIXED_TIMESTAMP = 1583020800000L;

    /**
     * 覆盖插件支持的全部标量类型 + 数组 + 嵌入文档（含 "document" 点号嵌套取值）。
     */
    private static final String COLUMNS_TYPES = "["
            + "{\"name\":\"name\",\"type\":\"string\"},"
            + "{\"name\":\"age\",\"type\":\"int\"},"
            + "{\"name\":\"salary\",\"type\":\"long\"},"
            + "{\"name\":\"score\",\"type\":\"double\"},"
            + "{\"name\":\"enabled\",\"type\":\"bool\"},"
            + "{\"name\":\"birthday\",\"type\":\"date\"},"
            + "{\"name\":\"tags\",\"type\":\"array\",\"splitter\":\",\"},"
            + "{\"name\":\"meta\",\"type\":\"document\"},"
            + "{\"name\":\"meta.city\",\"type\":\"document\"},"
            + "{\"name\":\"items\",\"type\":\"array\",\"splitter\":\",\"}"
            + "]";

    @Container
    private static final GenericContainer<?> MONGO =
            new GenericContainer<>(DockerImageName.parse("mongo:4.4"))
                    .withExposedPorts(27017)
                    // mongod 打印该日志时才开始接受连接，避免驱动过早连接
                    .waitingFor(Wait.forLogMessage(".*Waiting for connections.*", 1));

    /** 测试侧驱动，只用于准备数据与回查，不参与插件逻辑。 */
    private static MongoClient mongoClient;

    private static MongoDatabase database;

    @BeforeAll
    public static void setUpDatabase() {
        mongoClient = new MongoClient(MONGO.getHost(), MONGO.getMappedPort(27017));
        database = mongoClient.getDatabase(DATABASE);
        database.drop();

        insertTypeDocuments();
        insertQueryDocuments();
        insertSplitDocuments();
    }

    @AfterAll
    public static void tearDownDatabase() {
        if (mongoClient == null) {
            return;
        }
        if (MONGO.isRunning()) {
            database.getCollection(COLLECTION_TYPES).drop();
            database.getCollection(COLLECTION_QUERY).drop();
            database.getCollection(COLLECTION_SPLIT).drop();
            database.drop();
        }
        mongoClient.close();
    }

    @Test
    @DisplayName("全集合读取：字符串/整型/长整型/浮点/布尔/日期/数组/嵌套文档均正确映射为 Column")
    public void testReadAllTypes() {
        List<Record> records = read(COLLECTION_TYPES, COLUMNS_TYPES, null, 1);
        assertEquals(2, records.size(), "集合中的两条文档都应被读取出来");

        Map<String, Record> byName = indexByName(records);
        Record alice = byName.get("Alice");
        assertNotNull(alice, "应能读取到 name=Alice 的记录");

        assertEquals(10, alice.getColumnNumber(), "列数应与 column 配置一致");
        assertEquals(Column.Type.STRING, alice.getColumn(0).getType());
        assertEquals("Alice", alice.getColumn(0).asString());
        // mongo 中 int32 被映射为 LongColumn
        assertEquals(Column.Type.LONG, alice.getColumn(1).getType());
        assertEquals(30L, alice.getColumn(1).asLong().longValue());
        assertEquals(Column.Type.LONG, alice.getColumn(2).getType());
        assertEquals(12000L, alice.getColumn(2).asLong().longValue());
        assertEquals(Column.Type.DOUBLE, alice.getColumn(3).getType());
        assertEquals(95.5d, alice.getColumn(3).asDouble(), 0.0001d);
        assertEquals(Column.Type.BOOL, alice.getColumn(4).getType());
        assertEquals(Boolean.TRUE, alice.getColumn(4).asBoolean());
        assertEquals(Column.Type.DATE, alice.getColumn(5).getType());
        assertEquals(FIXED_TIMESTAMP, alice.getColumn(5).asDate().getTime());
        // 数组类型按 column 配置的 splitter 拼成字符串
        assertEquals(Column.Type.STRING, alice.getColumn(6).getType());
        assertEquals("a,b,c", alice.getColumn(6).asString());
        // 嵌入文档整体按字符串下发，形态是 Document#toJson() 的扩展 JSON
        assertEquals(Column.Type.STRING, alice.getColumn(7).getType());
        Document meta = Document.parse(alice.getColumn(7).asString());
        assertEquals("SH", meta.getString("city"),
                "嵌入文档应按扩展 JSON 下发，实际为: " + alice.getColumn(7).asString());
        assertEquals(3, ((Number) meta.get("level")).intValue(),
                "嵌入文档的数值字段不应被转成字符串，实际为: " + alice.getColumn(7).asString());
        // "document" 类型 + 点号列名可取出嵌套字段
        assertEquals("SH", alice.getColumn(8).asString());
        // 子文档数组：不能拼成 Document{{...}},Document{{...}}，要按扩展 JSON 下发
        String items = alice.getColumn(9).asString();
        assertTrue(!items.contains("Document{{"),
                "子文档数组不应出现 Document{{ 形态，实际为: " + items);
        Document itemsHolder = Document.parse("{\"v\":" + items + "}");
        List<?> itemsList = (List<?>) itemsHolder.get("v");
        assertEquals(2, itemsList.size(), "子文档数组长度不对: " + items);
        assertEquals("SH", ((Document) itemsList.get(0)).getString("city"));
        assertEquals("BJ", ((Document) itemsList.get(1)).getString("city"));

        Record bob = byName.get("Bob");
        assertNotNull(bob, "应能读取到 name=Bob 的记录");
        assertEquals(28L, bob.getColumn(1).asLong().longValue());
        assertEquals(Boolean.FALSE, bob.getColumn(4).asBoolean());
        assertEquals("BJ", bob.getColumn(8).asString());
    }

    @Test
    @DisplayName("query 过滤读取：只返回满足 query 条件的文档，且无匹配时返回空")
    public void testReadWithQueryFilter() {
        String columns = "[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"int\"}]";

        List<Record> matched = read(COLLECTION_QUERY, columns, "{\"city\":\"SH\"}", 1);
        assertEquals(2, matched.size(), "query city=SH 应命中两条文档");
        Map<String, Long> amountByName = new HashMap<String, Long>();
        for (Record record : matched) {
            amountByName.put(record.getColumn(0).asString(), record.getColumn(1).asLong());
        }
        assertEquals(Long.valueOf(100L), amountByName.get("one"));
        assertEquals(Long.valueOf(300L), amountByName.get("three"));

        List<Record> none = read(COLLECTION_QUERY, columns, "{\"city\":\"GZ\"}", 1);
        assertTrue(none.isEmpty(), "query 无匹配时不应产出任何 record");
    }

    @Test
    @DisplayName("多分片读取：split(3) 生成带 ObjectId 边界的 range，各分片并集恰好覆盖全集且不重复")
    public void testReadBySplittedRanges() {
        String columns = "[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"seq\",\"type\":\"int\"}]";

        List<Configuration> slices = split(COLLECTION_SPLIT, columns, null, 3);
        assertTrue(slices.size() >= 2,
                "adviceNumber=3 时应至少切分出 2 个分片（CollectionSplitUtil 真实切分生效），实际: " + slices.size());
        boolean hasBoundedRange = false;
        for (int i = 0; i < slices.size(); i++) {
            Object lowerBound = slices.get(i).get(KeyConstant.LOWER_BOUND);
            Object upperBound = slices.get(i).get(KeyConstant.UPPER_BOUND);
            assertNotNull(lowerBound, "第 " + i + " 个分片的下界不应为空");
            assertNotNull(upperBound, "第 " + i + " 个分片的上界不应为空");
            if (!"min".equals(lowerBound) || !"max".equals(upperBound)) {
                hasBoundedRange = true;
            }
        }
        assertTrue(hasBoundedRange, "切分结果中应存在以 ObjectId 为边界的 range，而不是只有一个全量分片");

        List<Record> records = readSlices(slices);
        assertEquals(6, records.size(), "所有分片读取的文档总数应等于集合总数");

        List<Long> seqs = new ArrayList<Long>();
        for (Record record : records) {
            seqs.add(record.getColumn(1).asLong());
        }
        assertEquals(6, new HashSet<Long>(seqs).size(), "分片之间不应产生重复文档");
        for (long expected = 1L; expected <= 6L; expected++) {
            assertTrue(seqs.contains(expected), "分片读取结果应包含 seq=" + expected);
        }
    }

    // ------------------------------------------------------------------
    // 测试数据
    // ------------------------------------------------------------------

    private static void insertTypeDocuments() {
        MongoCollection<Document> collection = database.getCollection(COLLECTION_TYPES);
        collection.insertMany(Arrays.asList(
                new Document("_id", new ObjectId())
                        .append("name", "Alice")
                        .append("age", 30)
                        .append("salary", 12000L)
                        .append("score", 95.5d)
                        .append("enabled", Boolean.TRUE)
                        .append("birthday", new Date(FIXED_TIMESTAMP))
                        .append("tags", Arrays.asList("a", "b", "c"))
                        .append("meta", new Document("city", "SH").append("level", 3))
                        .append("items", Arrays.asList(
                                new Document("city", "SH").append("level", 3),
                                new Document("city", "BJ").append("level", 2))),
                new Document("_id", new ObjectId())
                        .append("name", "Bob")
                        .append("age", 28)
                        .append("salary", 9000L)
                        .append("score", 88.25d)
                        .append("enabled", Boolean.FALSE)
                        .append("birthday", new Date(FIXED_TIMESTAMP - 86400000L))
                        .append("tags", Arrays.asList("x"))
                        .append("meta", new Document("city", "BJ").append("level", 2))
                        .append("items", Arrays.asList(
                                new Document("city", "SZ").append("level", 1)))));
    }

    private static void insertQueryDocuments() {
        MongoCollection<Document> collection = database.getCollection(COLLECTION_QUERY);
        collection.insertMany(Arrays.asList(
                new Document("_id", new ObjectId()).append("name", "one")
                        .append("city", "SH").append("amount", 100),
                new Document("_id", new ObjectId()).append("name", "two")
                        .append("city", "BJ").append("amount", 200),
                new Document("_id", new ObjectId()).append("name", "three")
                        .append("city", "SH").append("amount", 300)));
    }

    private static void insertSplitDocuments() {
        MongoCollection<Document> collection = database.getCollection(COLLECTION_SPLIT);
        List<Document> documents = new ArrayList<Document>();
        for (int i = 1; i <= 6; i++) {
            documents.add(new Document("_id", new ObjectId())
                    .append("name", "doc-" + i)
                    .append("seq", i));
        }
        collection.insertMany(documents);
    }

    // ------------------------------------------------------------------
    // 插件驱动
    // ------------------------------------------------------------------

    /**
     * 走完整的 Job(init/split) + Task(init/startRead) 路径读取数据。
     */
    private static List<Record> read(String collectionName, String columnsJson, String query, int adviceNumber) {
        return readSlices(split(collectionName, columnsJson, query, adviceNumber));
    }

    /**
     * 只执行 Job 侧逻辑（init + split），返回每个 Task 的切片配置。
     *
     * @param adviceNumber 传给 Job#split 的并发建议数，决定 CollectionSplitUtil 的切分行为
     */
    private static List<Configuration> split(String collectionName, String columnsJson, String query, int adviceNumber) {
        Configuration jobConf = Configuration.from(buildJobJson(collectionName, columnsJson, query));

        MongoDBReader.Job job = new MongoDBReader.Job();
        job.setPluginJobConf(jobConf);
        job.init();

        List<Configuration> slices = job.split(adviceNumber);
        assertNotNull(slices, "split 结果不应为 null");
        assertTrue(slices.size() >= 1, "split 结果不应为空");
        job.destroy();
        return slices;
    }

    /**
     * 依次驱动每个 Task 的 init/startRead 收集记录。
     */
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

    private static String buildJobJson(String collectionName, String columnsJson, String query) {
        StringBuilder json = new StringBuilder();
        json.append("{")
                .append("\"address\":[\"").append(MONGO.getHost()).append(":")
                .append(MONGO.getMappedPort(27017)).append("\"],")
                .append("\"database\":\"").append(DATABASE).append("\",")
                .append("\"collectionName\":\"").append(collectionName).append("\",")
                .append("\"column\":").append(columnsJson);
        if (query != null) {
            json.append(",\"query\":\"").append(escapeJson(query)).append("\"");
        }
        json.append("}");
        return json.toString();
    }

    private static String escapeJson(String json) {
        return json.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static Map<String, Record> indexByName(List<Record> records) {
        Map<String, Record> recordsByName = new HashMap<String, Record>();
        for (Record record : records) {
            recordsByName.put(record.getColumn(0).asString(), record);
        }
        return recordsByName;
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
        private Map<String, String> meta;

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
        public void setMeta(Map<String, String> meta) {
            this.meta = meta;
        }

        @Override
        public Map<String, String> getMeta() {
            return meta;
        }
    }
}