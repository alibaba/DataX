package com.alibaba.datax.plugin.reader.mongodbreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.util.Configuration;
import com.mongodb.MongoClient;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoCredential;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Aggregates;
import org.bson.Document;
import org.bson.conversions.Bson;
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
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * allowDiskUse 采样切分的 Stage-2 集成测试（issue #1647）。
 *
 * <p>复现条件（全部在 mongo:4.4 真实容器上实测标定，2026-12-24）：
 * <ul>
 *   <li>只读用户（内置 read 角色，不含 splitVector 权限）→ splitVector 探测报 13，
 *       强制走 $sample 降级切分；</li>
 *   <li>服务端排序内存限制 internalQueryMaxBlockingSortMemoryUsageBytes 调到 32KB：
 *       $sample 降级为阻塞排序时每条排序条目约 200B+（与文档大小无关，实测 200B 小文档
 *       与 64KB 大文档行为一致），adviceNumber=3 → 采样 300 条，排序条目总量 &gt; 64KB，
 *       32KB 限制下必然超限；</li>
 *   <li>带 query 的 $match + $sample + $project 管线：allowDiskUse=false/缺省 → 错误 292
 *       （Sort exceeded memory limit），采样失败被 CollectionSplitUtil 捕获后退化单 task；
 *       allowDiskUse=true → 服务端落盘排序，采样成功切出多分片。</li>
 * </ul>
 *
 * <p>容器带 --auth（MONGO_INITDB_ROOT_* 由镜像入口创建 root 并开启鉴权）；
 * initdb 临时 mongod 只绑容器内 loopback，映射端口要等正式 mongod 启动才可达，
 * 因此用 listeningPort 等待而不是日志等待（与 uri/option 集成测试一致）。
 * 本机没有 Docker（或未暴露 DOCKER_HOST）时由
 * {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("MongoDB Reader allowDiskUse 采样切分真实数据库集成测试（issue #1647）")
public class MongodbReaderAllowDiskUseIntegrationTest {

    private static final String MONGO_IMAGE = "mongo:4.4";
    private static final String DATABASE = "datax_it_diskuse";
    private static final String COLLECTION = "it_sample_split";
    private static final String ROOT_USER = "itroot";
    private static final String ROOT_PASSWORD = "itrootpass";
    private static final String READER_USER = "itreader";
    private static final String READER_PASSWORD = "itreaderpass";

    /** 排序内存限制 32KB：300 条排序条目（>64KB，实测标定）必然超限，稳定复现 292。 */
    private static final int SORT_MEMORY_LIMIT_BYTES = 32768;
    /** 与 CollectionSplitUtil.OVER_SAMPLING_MULTIPLE=100 对应：采样 300 条。 */
    private static final int ADVICE_NUMBER = 3;
    private static final int SAMPLE_SIZE = ADVICE_NUMBER * 100;
    private static final int TOTAL_DOCS = 400;
    private static final int MATCHED_DOCS = 250;
    private static final String QUERY = "{\"city\":\"SH\"}";
    private static final String COLUMNS_JSON =
            "[{\"name\":\"city\",\"type\":\"string\"},{\"name\":\"seq\",\"type\":\"int\"}]";

    @Container
    private static final GenericContainer<?> MONGO =
            new GenericContainer<>(DockerImageName.parse(MONGO_IMAGE))
                    .withExposedPorts(27017)
                    .withEnv("MONGO_INITDB_ROOT_USERNAME", ROOT_USER)
                    .withEnv("MONGO_INITDB_ROOT_PASSWORD", ROOT_PASSWORD)
                    .waitingFor(Wait.forListeningPort());

    /** 测试侧 root 驱动：调服务端参数、建只读用户、准备数据。 */
    private static MongoClient rootClient;
    /** 测试侧只读驱动：对照实验（splitVector 13 / 聚合 292），不参与插件逻辑。 */
    private static MongoClient readerClient;

    @BeforeAll
    public static void setUpServer() {
        String host = MONGO.getHost();
        int port = MONGO.getMappedPort(27017);
        rootClient = new MongoClient(new ServerAddress(host, port),
                Collections.singletonList(MongoCredential.createCredential(
                        ROOT_USER, "admin", ROOT_PASSWORD.toCharArray())));

        // 排序内存限制调低（服务端全局参数，本容器专用于本测试类）
        Document setParam = rootClient.getDatabase("admin").runCommand(new Document("setParameter", 1)
                .append("internalQueryMaxBlockingSortMemoryUsageBytes", SORT_MEMORY_LIMIT_BYTES));
        assertEquals(1.0, setParam.getDouble("ok"), "setParameter 应成功: " + setParam.toJson());
        Document getParam = rootClient.getDatabase("admin").runCommand(new Document("getParameter", 1)
                .append("internalQueryMaxBlockingSortMemoryUsageBytes", 1));
        assertEquals(SORT_MEMORY_LIMIT_BYTES, getParam.getInteger("internalQueryMaxBlockingSortMemoryUsageBytes"),
                "排序内存限制应已生效: " + getParam.toJson());

        // 只读用户：内置 read 角色不含 splitVector 权限（实测 getRole 确认），探测必报 13
        rootClient.getDatabase(DATABASE).runCommand(new Document("createUser", READER_USER)
                .append("pwd", READER_PASSWORD)
                .append("roles", Collections.singletonList(
                        new Document("role", "read").append("db", DATABASE))));

        List<Document> docs = new ArrayList<Document>();
        for (int i = 0; i < TOTAL_DOCS; i++) {
            docs.add(new Document("city", i < MATCHED_DOCS ? "SH" : "BJ").append("seq", i));
        }
        rootClient.getDatabase(DATABASE).getCollection(COLLECTION).insertMany(docs);

        readerClient = new MongoClient(new ServerAddress(host, port),
                Collections.singletonList(MongoCredential.createCredential(
                        READER_USER, DATABASE, READER_PASSWORD.toCharArray())));
    }

    @AfterAll
    public static void tearDownServer() {
        if (rootClient != null) {
            if (MONGO.isRunning()) {
                rootClient.getDatabase(DATABASE).drop();
            }
            rootClient.close();
        }
        if (readerClient != null) {
            readerClient.close();
        }
    }

    @Test
    @DisplayName("环境对照：只读身份 splitVector 报 13；采样聚合 false 报 292、true 成功")
    public void testEnvironmentReproducesIssue1647() {
        // splitVector 无权限 → 插件必然降级 $sample（错误码 13 在 CollectionSplitUtil 的降级白名单内）
        MongoCommandException sv = assertThrows(MongoCommandException.class, () ->
                readerClient.getDatabase(DATABASE).runCommand(new Document("splitVector", DATABASE + "." + COLLECTION)
                        .append("keyPattern", new Document("_id", 1))
                        .append("force", true)));
        assertEquals(13, sv.getErrorCode(), "只读用户 splitVector 应报 Unauthorized: " + sv.getMessage());

        // 与 CollectionSplitUtil.sampleSplitPoints 完全一致的管线形态
        MongoCollection<Document> coll = readerClient.getDatabase(DATABASE).getCollection(COLLECTION);
        List<Bson> pipeline = Arrays.asList(
                Aggregates.match(Document.parse(QUERY)),
                Aggregates.sample(SAMPLE_SIZE),
                Aggregates.project(new Document("_id", 1)));

        MongoCommandException noDisk = assertThrows(MongoCommandException.class, () ->
                coll.aggregate(pipeline).allowDiskUse(false).iterator().hasNext());
        assertEquals(292, noDisk.getErrorCode(),
                "32KB 排序限制下 300 条采样应触发 Sort exceeded memory limit: " + noDisk.getMessage());

        List<Document> withDisk = coll.aggregate(pipeline).allowDiskUse(true)
                .into(new ArrayList<Document>());
        assertEquals(MATCHED_DOCS, withDisk.size(), "allowDiskUse=true 应采样成功（匹配文档不足采样数时全量返回）");
    }

    @Test
    @DisplayName("缺省 allowDiskUse：采样 292 被捕获，退化单 task，数据仍完整可读")
    public void testOmittedDegradesToSingleTask() {
        List<Configuration> slices = split(null);
        assertEquals(1, slices.size(), "采样失败应退化为单 task: " + slices.size());
        assertEquals("min", slices.get(0).getString(KeyConstant.LOWER_BOUND));
        assertEquals("max", slices.get(0).getString(KeyConstant.UPPER_BOUND));

        // 退化单 task 不影响数据完整性（#1647 楼主当时的处境：能读但只有 1 个并发）
        List<Record> records = readSlices(slices);
        assertMatchedRecords(records);
    }

    @Test
    @DisplayName("allowDiskUse=false：显式禁止落盘，同样 292 退化单 task")
    public void testFalseDegradesToSingleTask() {
        List<Configuration> slices = split(Boolean.FALSE);
        assertEquals(1, slices.size(), "显式 false 应保持服务端默认行为（292 → 单 task）: " + slices.size());
        assertEquals("min", slices.get(0).getString(KeyConstant.LOWER_BOUND));
        assertEquals("max", slices.get(0).getString(KeyConstant.UPPER_BOUND));
    }

    @Test
    @DisplayName("allowDiskUse=true：采样落盘排序成功，切出 3 分片，并集恰好覆盖全部匹配文档")
    public void testTrueSplitsAndReadsAllMatched() {
        List<Configuration> slices = split(Boolean.TRUE);
        assertEquals(ADVICE_NUMBER, slices.size(), "采样成功应切出 adviceNumber 个分片: " + slices.size());
        assertEquals("min", slices.get(0).getString(KeyConstant.LOWER_BOUND));
        assertEquals("max", slices.get(slices.size() - 1).getString(KeyConstant.UPPER_BOUND));
        for (Configuration slice : slices) {
            assertEquals(Boolean.TRUE, slice.getBool(KeyConstant.IS_OBJECTID));
        }
        // 相邻分片边界衔接，中间边界是 ObjectId hex（24 位）而非 min/max
        for (int i = 1; i < slices.size(); i++) {
            String boundary = slices.get(i).getString(KeyConstant.LOWER_BOUND);
            assertEquals(slices.get(i - 1).getString(KeyConstant.UPPER_BOUND), boundary);
            assertEquals(24, boundary.length(), "ObjectId 边界应为 24 位 hex: " + boundary);
        }

        List<Record> records = readSlices(slices);
        assertMatchedRecords(records);
    }

    /** 断言读到的记录恰好是 query 匹配的 250 条：city 全 SH、seq 0..249 无重复无遗漏。 */
    private static void assertMatchedRecords(List<Record> records) {
        assertEquals(MATCHED_DOCS, records.size(), "应恰好读到全部匹配文档");
        Set<Integer> seqs = new HashSet<Integer>();
        for (Record record : records) {
            assertEquals("SH", record.getColumn(0).asString(), "query 过滤应生效");
            seqs.add(record.getColumn(1).asLong().intValue());
        }
        assertEquals(MATCHED_DOCS, seqs.size(), "分片并集不应有重复");
        for (int i = 0; i < MATCHED_DOCS; i++) {
            assertTrue(seqs.contains(i), "seq=" + i + " 不应遗漏");
        }
    }

    /** 走 Job(init/split) 真实切分；allowDiskUse=null 表示不配置该键。 */
    private static List<Configuration> split(Boolean allowDiskUse) {
        Configuration jobConf = Configuration.from(buildJobJson(allowDiskUse));
        MongoDBReader.Job job = new MongoDBReader.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        List<Configuration> slices = job.split(ADVICE_NUMBER);
        assertNotNull(slices, "split 结果不应为 null");
        assertTrue(slices.size() >= 1, "split 结果不应为空");
        job.destroy();
        return slices;
    }

    /** 依次驱动每个 Task 的 init/startRead 收集记录（与主集成测试同一模式）。 */
    private static List<Record> readSlices(List<Configuration> slices) {
        List<Record> records = new ArrayList<Record>();
        for (Configuration slice : slices) {
            MongoDBReader.Task task = new MongoDBReader.Task();
            task.setPluginJobConf(slice);
            task.setTaskPluginCollector(TestCollectors.noDirty());
            task.init();
            CollectingRecordSender sender = new CollectingRecordSender();
            task.startRead(sender);
            records.addAll(sender.getRecords());
            task.destroy();
        }
        return records;
    }

    private static String buildJobJson(Boolean allowDiskUse) {
        StringBuilder json = new StringBuilder();
        json.append("{")
                .append("\"address\":[\"").append(MONGO.getHost()).append(":")
                .append(MONGO.getMappedPort(27017)).append("\"],")
                .append("\"database\":\"").append(DATABASE).append("\",")
                .append("\"collectionName\":\"").append(COLLECTION).append("\",")
                .append("\"userName\":\"").append(READER_USER).append("\",")
                .append("\"userPassword\":\"").append(READER_PASSWORD).append("\",")
                .append("\"authDb\":\"").append(DATABASE).append("\",")
                .append("\"column\":").append(COLUMNS_JSON).append(",")
                .append("\"query\":\"").append(QUERY.replace("\\", "\\\\").replace("\"", "\\\"")).append("\"");
        if (allowDiskUse != null) {
            json.append(",\"allowDiskUse\":").append(allowDiskUse.booleanValue());
        }
        json.append("}");
        return json.toString();
    }
}