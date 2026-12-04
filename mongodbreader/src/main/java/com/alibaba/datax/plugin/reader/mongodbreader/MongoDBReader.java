package com.alibaba.datax.plugin.reader.mongodbreader;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.reader.mongodbreader.util.CollectionSplitUtil;
import com.alibaba.datax.plugin.reader.mongodbreader.util.MongoUtil;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;

import com.google.common.base.Joiner;
import com.google.common.base.Strings;
import com.mongodb.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Created by jianying.wcj on 2015/3/19 0019.
 * Modified by mingyan.zc on 2016/6/13.
 * Modified by mingyan.zc on 2017/7/5.
 */
public class MongoDBReader extends Reader {

    private static final Logger LOG = LoggerFactory.getLogger(MongoDBReader.class);

    public static class Job extends Reader.Job {

        private Configuration originalConfig = null;

        private MongoClient mongoClient;

        private String userName = null;
        private String password = null;

        @Override
        public List<Configuration> split(int adviceNumber) {
            return CollectionSplitUtil.doSplit(originalConfig,adviceNumber,mongoClient);
        }

        @Override
        public void init() {
            this.originalConfig = super.getPluginJobConf();
            this.userName = originalConfig.getString(KeyConstant.MONGO_USER_NAME, originalConfig.getString(KeyConstant.MONGO_USERNAME));
            this.password = originalConfig.getString(KeyConstant.MONGO_USER_PASSWORD, originalConfig.getString(KeyConstant.MONGO_PASSWORD));
            String database =  originalConfig.getString(KeyConstant.MONGO_DB_NAME, originalConfig.getString(KeyConstant.MONGO_DATABASE));
            String authDb =  originalConfig.getString(KeyConstant.MONGO_AUTHDB, database);
            this.mongoClient = MongoUtil.createMongoClient(this.originalConfig, userName, password, authDb);
        }

        @Override
        public void destroy() {

        }
    }


    public static class Task extends Reader.Task {

        private Configuration readerSliceConfig;

        private MongoClient mongoClient;

        private String userName = null;
        private String password = null;

        private String authDb = null;
        private String database = null;
        private String collection = null;

        private String query = null;

        private JSONArray mongodbColumnMeta = null;
        private Object lowerBound = null;
        private Object upperBound = null;
        private boolean isObjectId = true;
        private int cursorTimeoutInMs = KeyConstant.DEFAULT_CURSOR_TIMEOUT_MS;

        @Override
        public void startRead(RecordSender recordSender) {

            if(lowerBound== null || upperBound == null ||
                mongoClient == null || database == null ||
                collection == null  || mongodbColumnMeta == null) {
                throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,
                    MongoDBReaderErrorCode.ILLEGAL_VALUE.getDescription());
            }
            MongoDatabase db = mongoClient.getDatabase(database);
            MongoCollection<Document> col = db.getCollection(this.collection);

            MongoCursor<Document> dbCursor = null;
            Document filter = new Document();
            if (lowerBound.equals("min")) {
                if (!upperBound.equals("max")) {
                    filter.append(KeyConstant.MONGO_PRIMARY_ID, new Document("$lt", isObjectId ? new ObjectId(upperBound.toString()) : upperBound));
                }
            } else if (upperBound.equals("max")) {
                filter.append(KeyConstant.MONGO_PRIMARY_ID, new Document("$gte", isObjectId ? new ObjectId(lowerBound.toString()) : lowerBound));
            } else {
                filter.append(KeyConstant.MONGO_PRIMARY_ID, new Document("$gte", isObjectId ? new ObjectId(lowerBound.toString()) : lowerBound).append("$lt", isObjectId ? new ObjectId(upperBound.toString()) : upperBound));
            }
            if(!Strings.isNullOrEmpty(query)) {
                Document queryFilter = Document.parse(query);
                filter = new Document("$and", Arrays.asList(filter, queryFilter));
            }
            FindIterable findIterable = col.find(filter);
            if (this.cursorTimeoutInMs < 0) {
                // 小于 0 表示不限制游标超时，由使用方自行保证游标会被消费完或连接被关闭
                LOG.warn("cursorTimeoutInMs is '{} ms', cursor has no timeout.", this.cursorTimeoutInMs);
                findIterable.noCursorTimeout(true);
            } else {
                findIterable.maxTime(this.cursorTimeoutInMs, TimeUnit.MILLISECONDS);
            }
            dbCursor = findIterable.iterator();
            while (dbCursor.hasNext()) {
                Document item = dbCursor.next();
                Record record = recordSender.createRecord();
                Iterator columnItera = mongodbColumnMeta.iterator();
                while (columnItera.hasNext()) {
                    JSONObject column = (JSONObject)columnItera.next();
                    Object tempCol = item.get(column.getString(KeyConstant.COLUMN_NAME));
                    if (tempCol == null) {
                        if (KeyConstant.isDocumentType(column.getString(KeyConstant.COLUMN_TYPE))) {
                            String[] name = column.getString(KeyConstant.COLUMN_NAME).split("\\.");
                            if (name.length > 1) {
                                Object obj;
                                Document nestedDocument = item;
                                for (String str : name) {
                                    obj = nestedDocument.get(str);
                                    if (obj instanceof Document) {
                                        nestedDocument = (Document) obj;
                                    }
                                }

                                if (null != nestedDocument) {
                                    Document doc = nestedDocument;
                                    tempCol = doc.get(name[name.length - 1]);
                                }
                            }
                        }
                    }
                    if (tempCol == null) {
                        //continue; 这个不能直接continue会导致record到目的端错位
                        record.addColumn(new StringColumn(null));
                    }else if (tempCol instanceof Double) {
                        //TODO deal with Double.isNaN()
                        record.addColumn(new DoubleColumn((Double) tempCol));
                    } else if (tempCol instanceof Boolean) {
                        record.addColumn(new BoolColumn((Boolean) tempCol));
                    } else if (tempCol instanceof Date) {
                        record.addColumn(new DateColumn((Date) tempCol));
                    } else if (tempCol instanceof Integer) {
                        record.addColumn(new LongColumn((Integer) tempCol));
                    }else if (tempCol instanceof Long) {
                        record.addColumn(new LongColumn((Long) tempCol));
                    }else if (tempCol instanceof Document) {//兼容document数据类型
                        record.addColumn(new StringColumn(((Document) tempCol).toJson()));
                    } else {
                        if(KeyConstant.isArrayType(column.getString(KeyConstant.COLUMN_TYPE))) {
                            String splitter = column.getString(KeyConstant.COLUMN_SPLITTER);
                            ArrayList array = (ArrayList)tempCol;
                            if (containsDocument(array)) {
                                // 元素是文档时 join(splitter) 会拼出 Document{{a=1}},Document{{b=2}}
                                // 这种既不是合法 JSON、也无法再拆回数组的字符串，改按扩展 JSON 下发。
                                // 该分支不使用 splitter，因此不再强制要求配置它。
                                record.addColumn(new StringColumn(com.mongodb.util.JSON.serialize(array)));
                            } else if(Strings.isNullOrEmpty(splitter)) {
                                throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,
                                    MongoDBReaderErrorCode.ILLEGAL_VALUE.getDescription());
                            } else {
                                record.addColumn(new StringColumn(Joiner.on(splitter).join(array)));
                            }
                        } else {
                            record.addColumn(new StringColumn(docValueToJson(tempCol)));
                        }
                    }
                }
                recordSender.sendToWriter(record);
            }
        }

        @Override
        public void init() {
            this.readerSliceConfig = super.getPluginJobConf();
            this.userName = readerSliceConfig.getString(KeyConstant.MONGO_USER_NAME, readerSliceConfig.getString(KeyConstant.MONGO_USERNAME));
            this.password = readerSliceConfig.getString(KeyConstant.MONGO_USER_PASSWORD, readerSliceConfig.getString(KeyConstant.MONGO_PASSWORD));
            this.database = readerSliceConfig.getString(KeyConstant.MONGO_DB_NAME, readerSliceConfig.getString(KeyConstant.MONGO_DATABASE));
            this.authDb = readerSliceConfig.getString(KeyConstant.MONGO_AUTHDB, this.database);
            this.mongoClient = MongoUtil.createMongoClient(this.readerSliceConfig, userName, password, authDb);
            this.collection = readerSliceConfig.getString(KeyConstant.MONGO_COLLECTION_NAME);
            this.query = readerSliceConfig.getString(KeyConstant.MONGO_QUERY);
            this.mongodbColumnMeta = JSON.parseArray(readerSliceConfig.getString(KeyConstant.MONGO_COLUMN));
            this.lowerBound = readerSliceConfig.get(KeyConstant.LOWER_BOUND);
            this.upperBound = readerSliceConfig.get(KeyConstant.UPPER_BOUND);
            this.isObjectId = readerSliceConfig.getBool(KeyConstant.IS_OBJECTID);
            this.cursorTimeoutInMs = readerSliceConfig.getInt(KeyConstant.CURSOR_TIMEOUT_MS,
                    KeyConstant.DEFAULT_CURSOR_TIMEOUT_MS);
        }

        @Override
        public void destroy() {

        }

        /**
         * 把嵌套文档序列化成扩展 JSON 下发。
         *
         * <p>历史上这里用的是 {@code tempCol.toString()}：{@code org.bson.Document} 的
         * toString() 返回的是 {@code Document{{a=1}}} 这种调试字符串，不是合法 JSON，
         * 写端用 {@code JSON.parse} 解析时会失败；而 {@code BasicDBObject} 的 toString()
         * 恰好是合法 JSON——同一个字段的下发形态取决于驱动运行时返回哪个实现类，
         * 这对下游是不可依赖的。</p>
         *
         * <p>因此这里显式走 {@code toJson()}，让 {@code Document} 与 {@code BasicDBObject}
         * 输出一致的扩展 JSON（{@code { "a" : 1 }}）。非文档值保持原有 toString() 行为。</p>
         */
        private String docValueToJson(Object value) {
            if (value instanceof Document) {
                return ((Document) value).toJson();
            }
            if (value instanceof org.bson.BsonDocument) {
                return ((org.bson.BsonDocument) value).toJson();
            }
            return value.toString();
        }

        /**
         * 判断数组里是否含文档元素。
         *
         * <p>纯标量数组（例如 {@code ["a","b","c"]}）继续按 {@code splitter} 拼接，
         * 行为与本改动前一致；只要出现文档元素，拼接结果就不能再被下游当作
         * JSON 数组解析，因此改走扩展 JSON。</p>
         */
        private boolean containsDocument(List<?> array) {
            for (Object element : array) {
                if (element instanceof Document || element instanceof org.bson.BsonDocument) {
                    return true;
                }
                if (element instanceof Map) {
                    return true;
                }
            }
            return false;
        }

    }
}
