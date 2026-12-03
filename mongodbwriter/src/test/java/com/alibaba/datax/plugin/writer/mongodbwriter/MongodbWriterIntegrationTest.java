package com.alibaba.datax.plugin.writer.mongodbwriter;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.mongodb.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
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
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MongoDB Writer 的 Stage-2 集成测试：通过 Testcontainers 拉起真实 MongoDB 实例，
 * 直接驱动 MongoDBWriter 的 Job（init/split）与 Task（init/prepare/startWrite）代码路径，
 * 验证多类型写入、writeMode 覆盖写入与 preSql 预处理。
 *
 * <p>容器固定使用 mongo:4.4 镜像：插件依赖的 mongo-java-driver 3.2.2 只支持到
 * wire version 4，MongoDB 5.0+ 的 minWireVersion 已提升，老驱动无法握手；
 * mongo:4.4 的 minWireVersion 仍为 0，是能兼容该驱动的最高大版本。</p>
 *
 * <p>本机没有 Docker（或未暴露 DOCKER_HOST）时由
 * {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("MongoDB Writer 真实数据库集成测试")
public class MongodbWriterIntegrationTest {

    private static final String DATABASE = "datax_it";

    /** 每个用例使用独立集合，避免用例之间互相污染。 */
    private static final String COLLECTION_INSERT = "it_mongo_writer_insert";
    private static final String COLLECTION_REPLACE = "it_mongo_writer_replace";
    private static final String COLLECTION_PRESQL = "it_mongo_writer_presql";

    /** 2020-03-01T00:00:00Z，用作日期的固定期望值。 */
    private static final long FIXED_TIMESTAMP = 1583020800000L;

    /**
     * 覆盖 Writer 支持的主要类型：字符串 / int / long / double / bool / date /
     * 数组（string 与 int 两种元素类型）/ json（嵌套文档）。
     */
    private static final String COLUMNS_ALL_TYPES = "["
            + "{\"name\":\"name\",\"type\":\"string\"},"
            + "{\"name\":\"age\",\"type\":\"int\"},"
            + "{\"name\":\"salary\",\"type\":\"long\"},"
            + "{\"name\":\"score\",\"type\":\"double\"},"
            + "{\"name\":\"enabled\",\"type\":\"bool\"},"
            + "{\"name\":\"birthday\",\"type\":\"date\"},"
            + "{\"name\":\"tags\",\"type\":\"array\",\"splitter\":\",\",\"itemtype\":\"string\"},"
            + "{\"name\":\"nums\",\"type\":\"array\",\"splitter\":\",\",\"itemtype\":\"int\"},"
            + "{\"name\":\"meta\",\"type\":\"json\"}"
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
    }

    @AfterAll
    public static void tearDownDatabase() {
        if (mongoClient == null) {
            return;
        }
        if (MONGO.isRunning()) {
            database.getCollection(COLLECTION_INSERT).drop();
            database.getCollection(COLLECTION_REPLACE).drop();
            database.getCollection(COLLECTION_PRESQL).drop();
            database.drop();
        }
        mongoClient.close();
    }

    @Test
    @DisplayName("直接写入：字符串/整型/长整型/浮点/布尔/日期/数组/嵌套文档按配置类型正确落库")
    public void testWriteAllSupportedTypes() {
        List<Record> records = new ArrayList<Record>();
        records.add(allTypesRecord());
        write(COLLECTION_INSERT, COLUMNS_ALL_TYPES, null, null, records);

        MongoCollection<Document> collection = database.getCollection(COLLECTION_INSERT);
        assertEquals(1L, collection.count(), "一条 record 应写入一条文档");

        Document doc = collection.find().first();
        assertNotNull(doc, "写入后应能回查到文档");
        assertEquals("Bob", doc.getString("name"));
        // type=int 走 Integer.parseInt 分支，落库为 int32
        assertEquals(Integer.valueOf(28), doc.get("age"));
        // type=long 走 LongColumn 分支，落库为 int64
        assertEquals(Long.valueOf(9000L), doc.get("salary"));
        assertEquals(88.25d, ((Number) doc.get("score")).doubleValue(), 0.0001d);
        assertEquals(Boolean.FALSE, doc.get("enabled"));
        assertEquals(FIXED_TIMESTAMP, ((Date) doc.get("birthday")).getTime(), "日期字段落库后时间戳应保持一致");
        assertEquals(Arrays.asList("x", "y", "z"), doc.get("tags"), "string 数组应按 splitter 拆成数组落库");
        assertEquals(Arrays.asList(1, 2, 3), doc.get("nums"), "int 数组应按 itemtype 转成整型数组落库");

        Object meta = doc.get("meta");
        assertTrue(meta instanceof Map, "json 类型应落库为嵌套文档，实际为: " + meta);
        @SuppressWarnings("unchecked")
        Map<String, Object> metaMap = (Map<String, Object>) meta;
        assertEquals("BJ", metaMap.get("city"));
        assertEquals(Integer.valueOf(2), Integer.valueOf(((Number) metaMap.get("level")).intValue()));
    }

    @Test
    @DisplayName("覆盖写入：writeMode.isReplace=true 时按 replaceKey upsert，不产生重复文档")
    public void testWriteWithReplaceMode() {
        String columns = "[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"score\",\"type\":\"double\"}]";
        String writeMode = "{\"isReplace\":\"true\",\"replaceKey\":\"name\"}";

        write(COLLECTION_REPLACE, columns, writeMode, null,
                Arrays.asList(record(new Object[]{new StringColumn("dup"), new DoubleColumn(1.0d)})));

        MongoCollection<Document> collection = database.getCollection(COLLECTION_REPLACE);
        assertEquals(1L, collection.count(), "首次写入后应只有一条文档");
        assertEquals(1.0d, ((Number) collection.find().first().get("score")).doubleValue(), 0.0001d);

        // 同名记录再次写入应被替换，同时新增一条不同名的记录
        write(COLLECTION_REPLACE, columns, writeMode, null,
                Arrays.asList(
                        record(new Object[]{new StringColumn("dup"), new DoubleColumn(2.0d)}),
                        record(new Object[]{new StringColumn("other"), new DoubleColumn(3.0d)})));

        assertEquals(2L, collection.count(), "同名记录应被替换而不是追加，集合中应只有两条文档");
        Document dup = collection.find(new Document("name", "dup")).first();
        assertNotNull(dup);
        assertEquals(2.0d, ((Number) dup.get("score")).doubleValue(), 0.0001d, "覆盖写入后字段值应为最新值");
        Document other = collection.find(new Document("name", "other")).first();
        assertNotNull(other);
        assertEquals(3.0d, ((Number) other.get("score")).doubleValue(), 0.0001d);
    }

    @Test
    @DisplayName("preSql 预处理：prepare 阶段的 drop 配置会先清空目标集合再写入")
    public void testPreSqlDropBeforeWrite() {
        // 先放一条历史数据，验证 preSql drop 是否生效
        database.getCollection(COLLECTION_PRESQL)
                .insertOne(new Document("name", "stale").append("score", 99.0d));

        String columns = "[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"score\",\"type\":\"double\"}]";
        write(COLLECTION_PRESQL, columns, null, "{\"type\":\"drop\"}",
                Arrays.asList(record(new Object[]{new StringColumn("fresh"), new DoubleColumn(1.5d)})));

        MongoCollection<Document> collection = database.getCollection(COLLECTION_PRESQL);
        assertEquals(1L, collection.count(), "preSql drop 后集合中应只剩本次写入的文档");
        Document doc = collection.find().first();
        assertNotNull(doc);
        assertEquals("fresh", doc.getString("name"));
    }

    // ------------------------------------------------------------------
    // 插件驱动
    // ------------------------------------------------------------------

    /**
     * 走完整的 Job(init/split) + Task(init/prepare/startWrite/destroy) 路径写入数据。
     *
     * @param writeMode writeMode 的 JSON 字符串，null 表示普通插入
     * @param preSql    预处理 JSON 字符串，null 表示不执行
     */
    private static void write(String collectionName, String columnsJson, String writeMode,
                              String preSql, List<Record> records) {
        Configuration jobConf = Configuration.from(
                buildJobJson(collectionName, columnsJson, writeMode, preSql));

        MongoDBWriter.Job job = new MongoDBWriter.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        job.prepare();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单集合写入应只切分出一个 Task");

        MongoDBWriter.Task task = new MongoDBWriter.Task();
        task.setPluginJobConf(slices.get(0));
        // 严格收集器：任何一条记录被判为脏数据都直接失败，避免"写入失败但测试通过"
        task.setTaskPluginCollector(new NoDirtyRecordCollector());
        task.init();
        task.prepare();
        task.startWrite(new ListRecordReceiver(records));
        task.destroy();

        job.post();
        job.destroy();
    }

    private static String buildJobJson(String collectionName, String columnsJson,
                                       String writeMode, String preSql) {
        StringBuilder json = new StringBuilder();
        json.append("{")
                .append("\"address\":[\"").append(MONGO.getHost()).append(":")
                .append(MONGO.getMappedPort(27017)).append("\"],")
                .append("\"dbName\":\"").append(DATABASE).append("\",")
                .append("\"collectionName\":\"").append(collectionName).append("\",")
                .append("\"column\":").append(columnsJson);
        if (writeMode != null) {
            json.append(",\"writeMode\":\"").append(escapeJson(writeMode)).append("\"");
        }
        if (preSql != null) {
            json.append(",\"preSql\":\"").append(escapeJson(preSql)).append("\"");
        }
        json.append("}");
        return json.toString();
    }

    private static String escapeJson(String json) {
        return json.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static Record allTypesRecord() {
        return record(new Object[]{
                new StringColumn("Bob"),
                new LongColumn(28L),
                new LongColumn(9000L),
                new DoubleColumn(88.25d),
                new BoolColumn(false),
                new DateColumn(new Date(FIXED_TIMESTAMP)),
                new StringColumn("x,y,z"),
                new StringColumn("1,2,3"),
                new StringColumn("{\"city\":\"BJ\",\"level\":2}")
        });
    }

    private static Record record(Object[] columns) {
        Record record = new TestRecord();
        for (Object column : columns) {
            record.addColumn((Column) column);
        }
        return record;
    }

    /**
     * 严格收集器：任何一条记录被判为脏数据都立即失败，避免"处理失败但测试通过"。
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