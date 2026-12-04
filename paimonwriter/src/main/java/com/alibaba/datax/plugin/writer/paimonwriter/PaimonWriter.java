package com.alibaba.datax.plugin.writer.paimonwriter;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.sink.TableCommit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

import static com.alibaba.datax.plugin.writer.paimonwriter.Key.*;
import static com.alibaba.datax.plugin.writer.paimonwriter.PaimonWriterErrorCode.*;

public class PaimonWriter extends Writer {

    private static final Logger LOG = LoggerFactory.getLogger(PaimonWriter.class);

    public static class Job extends Writer.Job {

        private Configuration originalConfig;

        @Override
        public void init() {
            this.originalConfig = super.getPluginJobConf();
            validate(originalConfig);

            String databaseName = originalConfig.getNecessaryValue(DATABASE_NAME, PAIMON_PARAM_LOST);
            String tableName = originalConfig.getNecessaryValue(TABLE_NAME, PAIMON_PARAM_LOST);

            // 建库/建表放在 Job 里做一次，避免多个 Task 并发建表
            Catalog catalog = PaimonCatalogUtils.createCatalog(originalConfig);
            try {
                PaimonCatalogUtils.createDatabaseIfNeeded(catalog, databaseName);
                PaimonCatalogUtils.createTableIfNeeded(catalog, originalConfig, databaseName, tableName);
            } finally {
                closeQuietly(catalog);
            }
        }

        @Override
        public List<Configuration> split(int mandatoryNumber) {
            if (originalConfig.getBool(OVERWRITE, false) && mandatoryNumber > 1) {
                throw DataXException.asDataXException(PAIMON_PARAM_ERROR,
                        String.format("%s=true 是整表覆盖，每个 channel 都会覆盖一遍，channel 必须为 1（当前 %s）。"
                                        + "多个 channel 写入请把 %s 设为 false。",
                                OVERWRITE, mandatoryNumber, OVERWRITE));
            }
            List<Configuration> list = new ArrayList<>(mandatoryNumber);
            for (int i = 0; i < mandatoryNumber; i++) {
                list.add(originalConfig.clone());
            }
            return list;
        }

        @Override
        public void prepare() {
        }

        @Override
        public void post() {
        }

        @Override
        public void destroy() {
        }
    }

    public static class Task extends Writer.Task {

        private Configuration sliceConfig;
        private Catalog catalog;
        private Table table;
        private PaimonRowConverter converter;
        private String databaseName;
        private String tableName;

        private boolean streamWrite;
        private int batchSize;

        private long writtenRows;
        private long commitIdentifier;

        @Override
        public void init() {
            this.sliceConfig = super.getPluginJobConf();
            this.databaseName = sliceConfig.getNecessaryValue(DATABASE_NAME, PAIMON_PARAM_LOST);
            this.tableName = sliceConfig.getNecessaryValue(TABLE_NAME, PAIMON_PARAM_LOST);
            this.streamWrite = isStreamWrite(sliceConfig);
            this.batchSize = sliceConfig.getInt(BATCH_SIZE, 1000);
            if (streamWrite && batchSize <= 0) {
                throw DataXException.asDataXException(PAIMON_PARAM_ERROR,
                        String.format("%s 必须大于 0，当前为 %s。", BATCH_SIZE, batchSize));
            }

            this.catalog = PaimonCatalogUtils.createCatalog(sliceConfig);
            this.table = getTable();

            LOG.info("Paimon 写入目标：{}.{}，catalogType={}，writeOption={}，表结构={}",
                    databaseName, tableName,
                    sliceConfig.getString(CATALOG_TYPE),
                    streamWrite ? WRITE_OPTION_STREAM : WRITE_OPTION_BATCH,
                    table.rowType());
        }

        @Override
        public void prepare() {
        }

        @Override
        public void startWrite(RecordReceiver recordReceiver) {
            this.converter = PaimonRowConverter.create(table.rowType());
            long startTime = System.currentTimeMillis();
            if (streamWrite) {
                writeStream(recordReceiver);
            } else {
                writeBatch(recordReceiver, sliceConfig.getBool(OVERWRITE, false));
            }
            LOG.info("{}.{} 写入完成，共 {} 行，耗时 {} ms。",
                    databaseName, tableName, writtenRows, System.currentTimeMillis() - startTime);
        }

        private void writeBatch(RecordReceiver recordReceiver, boolean overwrite) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            if (overwrite) {
                LOG.warn("{}={} 会覆盖整张表 {}.{}。", OVERWRITE, true, databaseName, tableName);
                builder = builder.withOverwrite();
            }
            BatchTableWrite tableWrite = builder.newWrite();
            BatchTableCommit tableCommit = builder.newCommit();

            Record record;
            List<CommitMessage> messages = null;
            try {
                while ((record = recordReceiver.getFromReader()) != null) {
                    tableWrite.write(converter.convert(record));
                    writtenRows++;
                }
                if (overwrite && writtenRows == 0) {
                    throw DataXException.asDataXException(PAIMON_PARAM_ERROR,
                            String.format("%s=true 但本次没有读到任何数据，已放弃整表覆盖提交，避免清空 %s.%s。",
                                    OVERWRITE, databaseName, tableName));
                }
                // prepareCommit() 会等本批 compaction 结束，合并结果随本次提交一起生效
                messages = tableWrite.prepareCommit();
                tableCommit.commit(messages);
            } catch (DataXException e) {
                abortQuietly(tableCommit, messages);
                throw e;
            } catch (Exception e) {
                abortQuietly(tableCommit, messages);
                throw DataXException.asDataXException(PAIMON_WRITE_ERROR,
                        String.format("写入 %s.%s 失败：%s", databaseName, tableName, e.getMessage()), e);
            } finally {
                closeQuietly(tableWrite);
                closeQuietly(tableCommit);
            }
        }

        private void writeStream(RecordReceiver recordReceiver) {
            StreamWriteBuilder builder = table.newStreamWriteBuilder();
            StreamTableWrite tableWrite = builder.newWrite();
            StreamTableCommit tableCommit = builder.newCommit();

            Record record;
            long pendingRows = 0;
            List<CommitMessage> messages = null;
            try {
                while ((record = recordReceiver.getFromReader()) != null) {
                    tableWrite.write(converter.convert(record));
                    writtenRows++;
                    pendingRows++;
                    if (pendingRows >= batchSize) {
                        messages = tableWrite.prepareCommit(false, ++commitIdentifier);
                        tableCommit.commit(commitIdentifier, messages);
                        messages = null;
                        pendingRows = 0;
                    }
                }
                if (pendingRows > 0 || commitIdentifier >= 0) {
                    // 最后一次提交等 compaction 结束，否则收尾时的合并结果没有提交机会
                    messages = tableWrite.prepareCommit(true, ++commitIdentifier);
                    tableCommit.commit(commitIdentifier, messages);
                    messages = null;
                }
            } catch (DataXException e) {
                abortQuietly(tableCommit, messages);
                throw e;
            } catch (Exception e) {
                abortQuietly(tableCommit, messages);
                throw DataXException.asDataXException(PAIMON_WRITE_ERROR,
                        String.format("写入 %s.%s 失败：%s", databaseName, tableName, e.getMessage()), e);
            } finally {
                closeQuietly(tableWrite);
                closeQuietly(tableCommit);
            }
        }

        @Override
        public void post() {
        }

        @Override
        public void destroy() {
            closeQuietly(catalog);
        }

        private Table getTable() {
            try {
                return catalog.getTable(Identifier.create(databaseName, tableName));
            } catch (Exception e) {
                throw DataXException.asDataXException(PAIMON_ERROR_TABLE,
                        String.format("读取表 [%s.%s] 失败，请确认表已创建：%s",
                                databaseName, tableName, e.getMessage()), e);
            }
        }
    }

    private static boolean isStreamWrite(Configuration conf) {
        String writeOption = conf.getNecessaryValue(WRITE_OPTION, PAIMON_PARAM_LOST).trim().toLowerCase();
        if (WRITE_OPTION_BATCH.equals(writeOption) || WRITE_OPTION_BATCH_ALIAS.equals(writeOption)) {
            return false;
        }
        if (WRITE_OPTION_STREAM.equals(writeOption) || WRITE_OPTION_STREAM_ALIAS.equals(writeOption)) {
            return true;
        }
        throw DataXException.asDataXException(PAIMON_PARAM_ERROR,
                String.format("不支持的 %s=[%s]，可选值：%s / %s。",
                        WRITE_OPTION, writeOption, WRITE_OPTION_BATCH, WRITE_OPTION_STREAM));
    }

    private static void validate(Configuration conf) {
        conf.getNecessaryValue(CATALOG_TYPE, PAIMON_PARAM_LOST);
        conf.getNecessaryValue(CATALOG_PATH, PAIMON_PARAM_LOST);
        conf.getNecessaryValue(DATABASE_NAME, PAIMON_PARAM_LOST);
        conf.getNecessaryValue(TABLE_NAME, PAIMON_PARAM_LOST);
        conf.getNecessaryValue(WRITE_OPTION, PAIMON_PARAM_LOST);
        boolean stream = isStreamWrite(conf);
        if (conf.getBool(OVERWRITE, false) && stream) {
            throw DataXException.asDataXException(PAIMON_PARAM_ERROR,
                    String.format("%s=true 只支持 %s=%s（stream_insert 是多次提交，没有整表覆盖语义）。",
                            OVERWRITE, WRITE_OPTION, WRITE_OPTION_BATCH));
        }
        if (conf.getInt(BATCH_SIZE, 1000) <= 0 && stream) {
            throw DataXException.asDataXException(PAIMON_PARAM_ERROR,
                    String.format("%s 必须大于 0。", BATCH_SIZE));
        }
        // Paimon 的动态分桶（bucket=-1）必须走 write(row, bucket)，当前按主键算桶的路径不支持
        String bucketOption = PaimonCatalogUtils.bucketOption(conf);
        if ("-1".equals(bucketOption)) {
            throw DataXException.asDataXException(PAIMON_PARAM_ERROR,
                    "paimonConfig.bucket=-1（动态分桶）暂不支持，请改成固定的桶数（正整数）。");
        }
        // 列配置在 buildSchema 里校验；这里提前跑一次，让配置错误在 Job 阶段就暴露
        PaimonCatalogUtils.buildSchema(conf);
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception e) {
            LOG.warn("关闭 {} 失败：{}", closeable.getClass().getSimpleName(), e.getMessage());
        }
    }

    private static void abortQuietly(TableCommit commit, List<CommitMessage> messages) {
        if (commit == null || messages == null) {
            return;
        }
        try {
            commit.abort(messages);
        } catch (Exception e) {
            LOG.warn("abort 未提交的 commit message 失败：{}", e.getMessage());
        }
    }
}