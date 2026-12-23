package com.alibaba.datax.plugin.reader.mongodbreader.util;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.reader.mongodbreader.KeyConstant;
import com.alibaba.datax.plugin.reader.mongodbreader.MongoDBReaderErrorCode;
import com.google.common.base.Strings;
import com.mongodb.MongoClient;
import com.mongodb.MongoCommandException;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Aggregates;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Created by jianying.wcj on 2015/3/19 0019.
 * Modified by mingyan.zc on 2016/6/13.
 * Modified by mingyan.zc on 2017/7/5.
 */
public class CollectionSplitUtil {

    private static final Logger LOG = LoggerFactory.getLogger(CollectionSplitUtil.class);

    /**
     * 随机采样得到的切分点个数相对于 channel 数的放大倍数。
     * 采样点越多，切分出来的区间越均匀，但采样本身的开销也越大。
     */
    private static final int OVER_SAMPLING_MULTIPLE = 100;

    public static List<Configuration> doSplit(
        Configuration originalSliceConfig, int adviceNumber, MongoClient mongoClient) {

        List<Configuration> confList = new ArrayList<Configuration>();

        String dbName = originalSliceConfig.getString(KeyConstant.MONGO_DB_NAME, originalSliceConfig.getString(KeyConstant.MONGO_DATABASE));

        String collName = originalSliceConfig.getString(KeyConstant.MONGO_COLLECTION_NAME);

        if(Strings.isNullOrEmpty(dbName) || Strings.isNullOrEmpty(collName) || mongoClient == null) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,
                MongoDBReaderErrorCode.ILLEGAL_VALUE.getDescription());
        }

        boolean isObjectId = isPrimaryIdObjectId(mongoClient, dbName, collName);
        String query = originalSliceConfig.getString(KeyConstant.MONGO_QUERY);

        Boolean allowDiskUse = originalSliceConfig.getBool(KeyConstant.MONGO_ALLOW_DISK_USE);
        List<Range> rangeList = doSplitCollection(adviceNumber, mongoClient, dbName, collName,
                isObjectId, query, allowDiskUse);
        for(Range range : rangeList) {
            Configuration conf = originalSliceConfig.clone();
            conf.set(KeyConstant.LOWER_BOUND, range.lowerBound);
            conf.set(KeyConstant.UPPER_BOUND, range.upperBound);
            conf.set(KeyConstant.IS_OBJECTID, isObjectId);
            confList.add(conf);
        }
        return confList;
    }


    private static boolean isPrimaryIdObjectId(MongoClient mongoClient, String dbName, String collName) {
        MongoDatabase database = mongoClient.getDatabase(dbName);
        MongoCollection<Document> col = database.getCollection(collName);
        Document doc = col.find().limit(1).first();
        if (doc == null) {
            return false;
        }
        Object id = doc.get(KeyConstant.MONGO_PRIMARY_ID);
        if (id instanceof ObjectId) {
            return true;
        }
        return false;
    }

    // split the collection into multiple chunks, each chunk specifies a range
    private static List<Range> doSplitCollection(int adviceNumber, MongoClient mongoClient,
                                                 String dbName, String collName, boolean isObjectId,
                                                 String query, Boolean allowDiskUse) {

        MongoDatabase database = mongoClient.getDatabase(dbName);
        List<Range> rangeList = new ArrayList<Range>();
        if (adviceNumber == 1) {
            Range range = new Range();
            range.lowerBound = "min";
            range.upperBound = "max";
            return Arrays.asList(range);
        }

        Document result = database.runCommand(new Document("collStats", collName));
        long docCount = readDocCount(result, adviceNumber);
        if (docCount == 0) {
            Range range = new Range();
            range.lowerBound = "min";
            range.upperBound = "max";
            return Arrays.asList(range);
        }
        int avgObjSize = 1;
        Object avgObjSizeObj = result.get("avgObjSize");
        if (avgObjSizeObj instanceof Integer) {
            avgObjSize = ((Integer) avgObjSizeObj).intValue();
        } else if (avgObjSizeObj instanceof Double) {
            avgObjSize = ((Double) avgObjSizeObj).intValue();
        }
        int splitPointCount = adviceNumber - 1;
        long chunkDocCount = docCount / adviceNumber;
        ArrayList<Object> splitPoints = new ArrayList<Object>();

        // test if user has splitVector role(clusterManager)
        boolean supportSplitVector = true;
        try {
            database.runCommand(new Document("splitVector", dbName + "." + collName)
                .append("keyPattern", new Document(KeyConstant.MONGO_PRIMARY_ID, 1))
                .append("force", true));
        } catch (MongoCommandException e) {
            if (e.getErrorCode() == KeyConstant.MONGO_UNAUTHORIZED_ERR_CODE ||
                e.getErrorCode() == KeyConstant.MONGO_ILLEGALOP_ERR_CODE ||
                e.getErrorCode() == KeyConstant.MONGO_COMMAND_NOT_FOUND_ERR_CODE) {
                // 13/20：无权限；59：服务端未实现 splitVector（部分 MongoDB 兼容服务）。
                // 都退化为不依赖 splitVector 的 $sample 切分。
                LOG.warn("splitVector is unavailable (error code {}: {}), fallback to $sample split",
                    e.getErrorCode(), e.getErrorMessage());
                supportSplitVector = false;
            } else {
                // 其他错误码不能吞掉，直接抛出，避免掩盖真实故障
                throw e;
            }
        }

        if (supportSplitVector) {
            boolean forceMedianSplit = false;
            long maxChunkSize = (docCount / splitPointCount - 1) * 2 * avgObjSize / (1024 * 1024);
            //int maxChunkSize = (chunkDocCount - 1) * 2 * avgObjSize / (1024 * 1024);
            if (maxChunkSize < 1) {
                forceMedianSplit = true;
            }
            if (!forceMedianSplit) {
                result = database.runCommand(new Document("splitVector", dbName + "." + collName)
                    .append("keyPattern", new Document(KeyConstant.MONGO_PRIMARY_ID, 1))
                    .append("maxChunkSize", maxChunkSize)
                    .append("maxChunkObjects", chunkDocCount * 2)
                    .append("maxSplitPoints", adviceNumber - 1));
            } else {
                result = database.runCommand(new Document("splitVector", dbName + "." + collName)
                    .append("keyPattern", new Document(KeyConstant.MONGO_PRIMARY_ID, 1))
                    .append("force", true));
            }
            ArrayList<Document> splitKeys = result.get("splitKeys", ArrayList.class);

            for (int i = 0; i < splitKeys.size(); i++) {
                Document splitKey = splitKeys.get(i);
                Object id = splitKey.get(KeyConstant.MONGO_PRIMARY_ID);
                if (isObjectId) {
                    ObjectId oid = (ObjectId)id;
                    splitPoints.add(oid.toHexString());
                } else {
                    splitPoints.add(id);
                }
            }
        } else {
            // splitVector 不可用（无权限或服务端未实现）时，用 $sample 随机抽样得到切分点。
            // 不能沿用 skip 分页：驱动 FindIterable#skip 只接受 int，文档数超过
            // Integer.MAX_VALUE 时无法表达偏移量，且深分页本身代价极高。
            sampleSplitPoints(database, collName, adviceNumber, query, allowDiskUse, isObjectId, splitPoints);
        }

        Object lastObjectId = "min";
        for (Object splitPoint : splitPoints) {
            Range range = new Range();
            range.lowerBound = lastObjectId;
            lastObjectId = splitPoint;
            range.upperBound = lastObjectId;
            rangeList.add(range);
        }
        Range range = new Range();
        range.lowerBound = lastObjectId;
        range.upperBound = "max";
        rangeList.add(range);

        return rangeList;
    }

    /**
     * 读取 collStats 返回的文档数。
     *
     * <p>count 的 BSON 类型不随业务固定：小集合是 int32，超过 2^31-1 的集合由
     * MongoDB 返回 int64/double，时序集合（time series）则完全不返回 count。
     * 因此不能直接用 {@code Document#getInteger}，否则大集合会抛
     * ClassCastException、时序集合会抛 NullPointerException。</p>
     */
    static long readDocCount(Document collStats, int adviceNumber) {
        Object docCountObj = collStats.get("count");
        if (docCountObj instanceof Number) {
            long docCount = ((Number) docCountObj).longValue();
            LOG.info("collStats count: {}, channel: {}", docCount, adviceNumber);
            return docCount;
        }

        // 时序集合的 collStats 不带 count，退化为单 task
        LOG.warn("collStats has no count (type: {}), fallback to single task",
                docCountObj == null ? "absent" : docCountObj.getClass().getName());
        return 0L;
    }

    /**
     * 用 $sample 抽取切分点。
     *
     * <p>采样点个数取 {@code channel * OVER_SAMPLING_MULTIPLE}，排序后按
     * {@code OVER_SAMPLING_MULTIPLE} 的步长取点，使切分结果在 _id 上分布均匀。
     * 采样失败（例如集合数据量不足以采样）时退化为单 task。</p>
     */
    private static void sampleSplitPoints(MongoDatabase database, String collName, int adviceNumber,
                                          String query, Boolean allowDiskUse, boolean isObjectId,
                                          List<Object> splitPoints) {
        MongoCollection<Document> col = database.getCollection(collName);
        int sampleCnt = adviceNumber * OVER_SAMPLING_MULTIPLE;
        try {
            List<Bson> pipeline = new ArrayList<Bson>();
            if (!Strings.isNullOrEmpty(query)) {
                LOG.info("split use query filter: {}", query);
                pipeline.add(Aggregates.match(Document.parse(query)));
            }
            pipeline.add(Aggregates.sample(sampleCnt));
            pipeline.add(Aggregates.project(new Document(KeyConstant.MONGO_PRIMARY_ID, 1)));

            AggregateIterable<Document> samples = col.aggregate(pipeline);
            if (allowDiskUse != null) {
                samples.allowDiskUse(allowDiskUse);
            }
            List<Object> sampleValues = new ArrayList<Object>();
            for (Document doc : samples) {
                Object value = doc.get(KeyConstant.MONGO_PRIMARY_ID);
                if (value != null) {
                    sampleValues.add(value);
                }
            }
            sortSampleValues(sampleValues);

            LOG.info("use $sample to split collection, sampleCnt: {}, interval: {}, sample size: {}",
                    sampleCnt, OVER_SAMPLING_MULTIPLE, sampleValues.size());
            for (int i = 1; i < sampleValues.size(); i++) {
                if (i % OVER_SAMPLING_MULTIPLE != 0) {
                    continue;
                }
                Object splitPoint = sampleValues.get(i);
                if (isObjectId && splitPoint instanceof ObjectId) {
                    splitPoints.add(((ObjectId) splitPoint).toHexString());
                } else {
                    splitPoints.add(splitPoint);
                }
            }
        } catch (Exception e) {
            LOG.warn("Error occurred while split with $sample: {}", e.getMessage());
            LOG.info("It's going to split to one single task with range [min,max]");
        }
    }

    private static void sortSampleValues(List<Object> sampleValues) {
        sampleValues.sort((o1, o2) -> {
            if (o1 instanceof ObjectId && o2 instanceof ObjectId) {
                return ((ObjectId) o1).toHexString().compareTo(((ObjectId) o2).toHexString());
            }
            if (o1 instanceof Number && o2 instanceof Number) {
                return Long.compare(((Number) o1).longValue(), ((Number) o2).longValue());
            }
            return String.valueOf(o1).compareTo(String.valueOf(o2));
        });
    }
}

class Range {
    Object lowerBound;
    Object upperBound;
}
