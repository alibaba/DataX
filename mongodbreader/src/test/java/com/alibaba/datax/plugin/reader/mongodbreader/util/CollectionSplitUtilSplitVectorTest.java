package com.alibaba.datax.plugin.reader.mongodbreader.util;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.reader.mongodbreader.KeyConstant;
import com.mongodb.MongoClient;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.stubbing.Answer;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * splitVector 探测失败时的切分降级行为（issue #711：no such cmd: splitVector, code 59）。
 *
 * <p>用 Mockito 模拟 MongoClient/MongoDatabase 的命令返回，不需要真实 MongoDB：
 * <ul>
 *   <li>13（Unauthorized）/ 20（IllegalOperation）/ 59（CommandNotFound）都属于
 *       「splitVector 不可用」，应降级为 $sample 切分；$sample 也失败时退化为单 task；</li>
 *   <li>其他错误码必须原样抛出，不能被探测逻辑吞掉；</li>
 *   <li>splitVector 可用时的原有切分路径保持不变。</li>
 * </ul>
 */
public class CollectionSplitUtilSplitVectorTest {

    private static final String DB = "split_db";
    private static final String COLL = "split_coll";
    private static final int ADVICE_NUMBER = 3;
    /** 与 CollectionSplitUtil.OVER_SAMPLING_MULTIPLE 一致：采样 300 条、每 100 条取一个切分点。 */
    private static final int SAMPLE_SIZE = ADVICE_NUMBER * 100;

    private MongoClient mongoClient;
    private MongoDatabase database;
    private MongoCollection<Document> collection;
    private FindIterable<Document> findIterable;

    @BeforeEach
    @SuppressWarnings("unchecked")
    public void setUp() {
        mongoClient = mock(MongoClient.class);
        database = mock(MongoDatabase.class);
        collection = mock(MongoCollection.class);
        findIterable = mock(FindIterable.class);

        when(mongoClient.getDatabase(DB)).thenReturn(database);
        when(database.getCollection(COLL)).thenReturn(collection);
        when(collection.find()).thenReturn(findIterable);
        when(findIterable.limit(1)).thenReturn(findIterable);
        // 默认首条文档不存在 → 主键按非 ObjectId 处理
        when(findIterable.first()).thenReturn(null);
    }

    @Test
    @DisplayName("code 59（no such cmd: splitVector）时降级为 $sample 切分，不再二次调用 splitVector")
    public void testCommandNotFoundFallsBackToSample() {
        stubCommands(3000, 100, invocation -> {
            throw commandError(59, "no such cmd: splitVector");
        });
        AggregateIterable<Document> aggregate = stubSample(numberSamples());

        List<Configuration> slices = CollectionSplitUtil.doSplit(jobConf(), ADVICE_NUMBER, mongoClient);

        verify(aggregate, never()).allowDiskUse(any());
        assertEquals(ADVICE_NUMBER, slices.size());
        assertBounds(slices.get(0), "min", 100);
        assertBounds(slices.get(1), 100, 200);
        assertBounds(slices.get(2), 200, "max");
        for (Configuration slice : slices) {
            assertEquals(false, slice.get(KeyConstant.IS_OBJECTID));
        }
        // 只允许探测那一次 splitVector，失败后不得再发起第二次
        assertEquals(1, countCommand("splitVector"));
    }

    @Test
    @DisplayName("code 13（Unauthorized）时仍走 $sample 切分（原有行为回归）")
    public void testUnauthorizedFallsBackToSample() {
        stubCommands(3000, 100, invocation -> {
            throw commandError(13, "not authorized on " + DB + " to execute command");
        });
        stubSample(numberSamples());

        List<Configuration> slices = CollectionSplitUtil.doSplit(jobConf(), ADVICE_NUMBER, mongoClient);

        assertEquals(ADVICE_NUMBER, slices.size());
        assertBounds(slices.get(0), "min", 100);
        assertBounds(slices.get(2), 200, "max");
        assertEquals(1, countCommand("splitVector"));
    }

    @Test
    @DisplayName("code 20（IllegalOperation）时仍走 $sample 切分（原有行为回归）")
    public void testIllegalOperationFallsBackToSample() {
        stubCommands(3000, 100, invocation -> {
            throw commandError(20, "illegal operation");
        });
        stubSample(numberSamples());

        List<Configuration> slices = CollectionSplitUtil.doSplit(jobConf(), ADVICE_NUMBER, mongoClient);

        assertEquals(ADVICE_NUMBER, slices.size());
        assertBounds(slices.get(0), "min", 100);
        assertBounds(slices.get(2), 200, "max");
        assertEquals(1, countCommand("splitVector"));
    }

    @Test
    @DisplayName("code 59 且 $sample 也失败时退化为单 task [min, max]")
    public void testCommandNotFoundWithSampleFailureDegradesToSingleTask() {
        stubCommands(3000, 100, invocation -> {
            throw commandError(59, "no such cmd: splitVector");
        });
        when(collection.aggregate(anyList()))
                .thenThrow(new MongoTimeoutException("Timed out after 30000 ms while waiting for a server"));

        List<Configuration> slices = CollectionSplitUtil.doSplit(jobConf(), ADVICE_NUMBER, mongoClient);

        assertEquals(1, slices.size());
        assertBounds(slices.get(0), "min", "max");
    }

    @Test
    @DisplayName("code 59 且主键为 ObjectId 时，$sample 切分点输出为 hex 字符串")
    @SuppressWarnings("unchecked")
    public void testCommandNotFoundFallsBackToSampleWithObjectId() {
        when(findIterable.first()).thenReturn(new Document(KeyConstant.MONGO_PRIMARY_ID, new ObjectId()));
        stubCommands(3000, 100, invocation -> {
            throw commandError(59, "no such cmd: splitVector");
        });
        List<Document> samples = objectIdSamples();
        stubSample(samples);

        List<Configuration> slices = CollectionSplitUtil.doSplit(jobConf(), ADVICE_NUMBER, mongoClient);

        assertEquals(ADVICE_NUMBER, slices.size());
        String point1 = ((ObjectId) samples.get(100).get(KeyConstant.MONGO_PRIMARY_ID)).toHexString();
        String point2 = ((ObjectId) samples.get(200).get(KeyConstant.MONGO_PRIMARY_ID)).toHexString();
        assertBounds(slices.get(0), "min", point1);
        assertBounds(slices.get(1), point1, point2);
        assertBounds(slices.get(2), point2, "max");
        for (Configuration slice : slices) {
            assertEquals(true, slice.get(KeyConstant.IS_OBJECTID));
        }
    }

    @Test
    @DisplayName("其他错误码（如 96 OperationFailed）必须原样抛出，不得吞掉或降级")
    public void testOtherCommandErrorPropagates() {
        MongoCommandException boom = commandError(96, "operation failed");
        stubCommands(3000, 100, invocation -> {
            throw boom;
        });

        MongoCommandException e = assertThrows(MongoCommandException.class,
                () -> CollectionSplitUtil.doSplit(jobConf(), ADVICE_NUMBER, mongoClient));

        assertSame(boom, e);
        assertEquals(96, e.getErrorCode());
        // 探测失败即抛出：不得再发起第二次 splitVector，也不得悄悄走 $sample
        assertEquals(1, countCommand("splitVector"));
        verify(collection, never()).aggregate(anyList());
    }

    @Test
    @DisplayName("探测抛出的非命令异常（如网络超时）同样原样抛出，不被吞掉")
    public void testNonCommandExceptionPropagates() {
        MongoTimeoutException boom = new MongoTimeoutException("Timed out after 30000 ms while waiting for a server");
        stubCommands(3000, 100, invocation -> {
            throw boom;
        });

        MongoTimeoutException e = assertThrows(MongoTimeoutException.class,
                () -> CollectionSplitUtil.doSplit(jobConf(), ADVICE_NUMBER, mongoClient));

        assertSame(boom, e);
        verify(collection, never()).aggregate(anyList());
    }

    @Test
    @DisplayName("降级采样时将显式配置的 allowDiskUse 传给聚合查询")
    public void testSampleDiskUse() {
        stubCommands(3000, 100, invocation -> {
            throw commandError(13, "not authorized");
        });
        for (boolean enabled : new boolean[]{true, false}) {
            Configuration conf = jobConf();
            conf.set("query", "{\"age\":{\"$gt\":10}}");
            conf.set("allowDiskUse", enabled);
            AggregateIterable<Document> aggregate = stubSample(numberSamples());

            List<Configuration> slices = CollectionSplitUtil.doSplit(conf, ADVICE_NUMBER, mongoClient);

            verify(aggregate).allowDiskUse(enabled);
            assertEquals(ADVICE_NUMBER, slices.size());
            assertBounds(slices.get(1), 100, 200);
        }
    }

    @Test
    @DisplayName("$sample 降级仍应用用户配置的 query 过滤条件")
    public void testSampleFallbackAppliesQueryFilter() {
        Configuration conf = Configuration.from(new Document()
                .append(KeyConstant.MONGO_DB_NAME, DB)
                .append(KeyConstant.MONGO_COLLECTION_NAME, COLL)
                .append(KeyConstant.MONGO_QUERY, "{\"age\":{\"$gt\":10}}")
                .toJson());
        stubCommands(3000, 100, invocation -> {
            throw commandError(59, "no such cmd: splitVector");
        });
        stubSample(numberSamples());

        CollectionSplitUtil.doSplit(conf, ADVICE_NUMBER, mongoClient);

        @SuppressWarnings("rawtypes")
        ArgumentCaptor<List> pipelineCaptor = ArgumentCaptor.forClass(List.class);
        verify(collection).aggregate(pipelineCaptor.capture());
        List<?> pipeline = pipelineCaptor.getValue();
        assertEquals(3, pipeline.size());
        BsonDocument firstStage = ((Bson) pipeline.get(0))
                .toBsonDocument(Document.class, MongoClient.getDefaultCodecRegistry());
        assertTrue(firstStage.containsKey("$match"), "第一个聚合阶段应是 query 对应的 $match");
        assertEquals(new BsonInt32(10),
                firstStage.getDocument("$match").getDocument("age").get("$gt"));
    }

    @Test
    @DisplayName("splitVector 可用时切分路径不变：按 splitKeys 生成区间，不走 $sample")
    public void testSplitVectorSuccessPathUnchanged() {
        ObjectId id1 = new ObjectId();
        ObjectId id2 = new ObjectId();
        when(findIterable.first()).thenReturn(new Document(KeyConstant.MONGO_PRIMARY_ID, new ObjectId()));
        // count/avgObjSize 使 maxChunkSize >= 1，第二次调用带 maxChunkSize，便于与探测命令区分
        stubCommands(300000, 1024, invocation -> {
            Document cmd = invocation.getArgument(0);
            if (cmd.containsKey("maxChunkSize")) {
                List<Document> splitKeys = new ArrayList<Document>();
                splitKeys.add(new Document(KeyConstant.MONGO_PRIMARY_ID, id1));
                splitKeys.add(new Document(KeyConstant.MONGO_PRIMARY_ID, id2));
                return new Document("splitKeys", splitKeys).append("ok", 1);
            }
            return new Document("ok", 1);
        });

        List<Configuration> slices = CollectionSplitUtil.doSplit(jobConf(), ADVICE_NUMBER, mongoClient);

        assertEquals(ADVICE_NUMBER, slices.size());
        assertBounds(slices.get(0), "min", id1.toHexString());
        assertBounds(slices.get(1), id1.toHexString(), id2.toHexString());
        assertBounds(slices.get(2), id2.toHexString(), "max");
        assertEquals(2, countCommand("splitVector"));
        verify(collection, never()).aggregate(anyList());
    }

    @Test
    @DisplayName("adviceNumber=1 时直接返回 [min, max]，不执行任何命令（原有行为回归）")
    public void testAdviceNumberOneSkipsAllCommands() {
        List<Configuration> slices = CollectionSplitUtil.doSplit(jobConf(), 1, mongoClient);

        assertEquals(1, slices.size());
        assertBounds(slices.get(0), "min", "max");
        verify(database, never()).runCommand(any(Bson.class));
    }

    @Test
    @DisplayName("collStats count=0 时直接返回 [min, max]，不调用 splitVector（原有行为回归）")
    public void testEmptyCollectionSkipsSplitVector() {
        stubCommands(0, 0, null);

        List<Configuration> slices = CollectionSplitUtil.doSplit(jobConf(), ADVICE_NUMBER, mongoClient);

        assertEquals(1, slices.size());
        assertBounds(slices.get(0), "min", "max");
        assertEquals(0, countCommand("splitVector"));
    }

    // ---------- 测试脚手架 ----------

    private static Configuration jobConf() {
        return Configuration.from("{\"dbName\":\"" + DB + "\",\"collectionName\":\"" + COLL + "\"}");
    }

    private static void assertBounds(Configuration slice, Object lower, Object upper) {
        assertEquals(lower, slice.get(KeyConstant.LOWER_BOUND));
        assertEquals(upper, slice.get(KeyConstant.UPPER_BOUND));
    }

    /** 构造与 issue #711 报文一致的服务端错误：{ ok: 0.0, errmsg: ..., code: ... }。 */
    private static MongoCommandException commandError(int code, String errmsg) {
        BsonDocument response = new BsonDocument("ok", new BsonDouble(0.0))
                .append("errmsg", new BsonString(errmsg))
                .append("code", new BsonInt32(code));
        return new MongoCommandException(response, new ServerAddress("127.0.0.1", 27017));
    }

    /**
     * 模拟 runCommand：collStats 返回指定计数，splitVector 交给定应答（返回结果或抛异常）。
     * splitVectorAnswer 为 null 时，任何 splitVector 调用都直接失败（用于不应调用的场景）。
     */
    private void stubCommands(long count, int avgObjSize, Answer<Document> splitVectorAnswer) {
        Document collStats = new Document("count", count).append("avgObjSize", avgObjSize);
        when(database.runCommand(any(Bson.class))).thenAnswer(invocation -> {
            Document cmd = invocation.getArgument(0);
            if (cmd.containsKey("collStats")) {
                return collStats;
            }
            if (cmd.containsKey("splitVector") && splitVectorAnswer != null) {
                return splitVectorAnswer.answer(invocation);
            }
            throw new AssertionError("unexpected command: " + cmd.toJson());
        });
    }

    /** 模拟 $sample 聚合：返回给定文档序列。 */
    @SuppressWarnings("unchecked")
    private AggregateIterable<Document> stubSample(List<Document> samples) {
        AggregateIterable<Document> aggregate = mock(AggregateIterable.class);
        MongoCursor<Document> cursor = mock(MongoCursor.class);
        final int[] position = {0};
        when(cursor.hasNext()).thenAnswer(invocation -> position[0] < samples.size());
        when(cursor.next()).thenAnswer(invocation -> samples.get(position[0]++));
        when(aggregate.iterator()).thenReturn(cursor);
        when(collection.aggregate(anyList())).thenReturn(aggregate);
        return aggregate;
    }

    /** 统计 runCommand 中某命令出现的次数。 */
    private long countCommand(String commandName) {
        ArgumentCaptor<Bson> captor = ArgumentCaptor.forClass(Bson.class);
        verify(database, atLeastOnce()).runCommand(captor.capture());
        long count = 0;
        for (Bson command : captor.getAllValues()) {
            assertTrue(command instanceof Document, "runCommand 入参应为 Document");
            if (((Document) command).containsKey(commandName)) {
                count++;
            }
        }
        return count;
    }

    /** _id 为 0..299 的采样文档，排序后第 100/200 条即切分点 100/200。 */
    private static List<Document> numberSamples() {
        List<Document> samples = new ArrayList<Document>();
        for (int i = 0; i < SAMPLE_SIZE; i++) {
            samples.add(new Document(KeyConstant.MONGO_PRIMARY_ID, i));
        }
        return samples;
    }

    /** _id 为确定性 ObjectId 的采样文档（末 4 字节递增，hex 排序与序号一致）。 */
    private static List<Document> objectIdSamples() {
        List<Document> samples = new ArrayList<Document>();
        for (int i = 0; i < SAMPLE_SIZE; i++) {
            byte[] bytes = new byte[12];
            bytes[8] = (byte) (i >>> 24);
            bytes[9] = (byte) (i >>> 16);
            bytes[10] = (byte) (i >>> 8);
            bytes[11] = (byte) i;
            samples.add(new Document(KeyConstant.MONGO_PRIMARY_ID, new ObjectId(bytes)));
        }
        return samples;
    }
}