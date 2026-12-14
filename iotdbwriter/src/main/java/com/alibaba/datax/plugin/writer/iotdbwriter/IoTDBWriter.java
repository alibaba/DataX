package com.alibaba.datax.plugin.writer.iotdbwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.util.Version;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.session.TableSessionBuilder;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.record.Tablet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class IoTDBWriter extends Writer {

    public static class Job extends Writer.Job {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);
        private Configuration jobConf;

        @Override
        public void init() {
            this.jobConf = super.getPluginJobConf();
            IoTDBWriterConfig.validateAndSetDefaults(jobConf);
        }

        /**
         * preSql 只在 Job 阶段执行一次。放在 Task 里会随并发 Task 各执行一次，
         * 先开始写入的 Task 写下的数据可能被后执行的清理语句删掉。
         */
        @Override
        public void prepare() {
            List<String> preSqls = jobConf.getList(Key.PRE_SQL, String.class);
            if (preSqls == null || preSqls.isEmpty()) {
                return;
            }
            boolean tableModel = "table".equals(jobConf.getString(Key.MODEL));
            Session treeSession = null;
            ITableSession tableSession = null;
            try {
                if (tableModel) {
                    tableSession = openTableSession(jobConf);
                } else {
                    treeSession = openTreeSession(jobConf);
                }
                for (String sql : preSqls) {
                    if (sql == null || sql.trim().isEmpty()) {
                        continue;
                    }
                    LOG.info("Executing IoTDB preSql: {}", sql);
                    if (tableModel) {
                        tableSession.executeNonQueryStatement(sql);
                    } else {
                        treeSession.executeNonQueryStatement(sql);
                    }
                }
            } catch (IoTDBConnectionException | StatementExecutionException e) {
                throw DataXException.asDataXException(IoTDBWriterErrorCode.WRITE_FAILED,
                        "An IoTDB preSql statement failed.", e);
            } finally {
                closeQuietly(treeSession, tableSession, LOG);
            }
        }

        @Override
        public List<Configuration> split(int mandatoryNumber) {
            List<Configuration> configs = new ArrayList<>();
            // 每个写 Task 对应一个读 Task；preSql 已在 Job.prepare 执行，不再下发给 Task。
            for (int i = 0; i < mandatoryNumber; i++) {
                Configuration clone = this.jobConf.clone();
                if (clone.get(Key.PRE_SQL) != null) {
                    clone.remove(Key.PRE_SQL);
                }
                configs.add(clone);
            }
            return configs;
        }

        @Override
        public void destroy() {
        }

    }

    public static class Task extends Writer.Task {
        private static final Logger LOG = LoggerFactory.getLogger(Task.class);
        private Configuration taskConf;

        // IoTDB原生读写工具
        private Session session;
        private ITableSession tableSession;
        private IoTDBTableWriterConfig tableConfig;
        private IoTDBTreeWriterConfig treeConfig;
        private IoTDBWriterRecordSchema.Contract recordSchema;
        private boolean tableModel;

        // 插入批次大小
        private int insertBatchSize;

        // 处理脏数据
        private TaskPluginCollector taskPluginCollector;

        private static List<String> resolveMeasurements(Configuration taskConf, IoTDBTreeWriterConfig treeConfig) {
            return treeConfig == null
                    ? taskConf.getList(Key.MEASUREMENTS, String.class)
                    : treeConfig.columnNames;
        }

        @Override
        public void init() {
            // 获取与本Task相关的配置，是Job的split方法返回的配置列表中的其中一个。
            this.taskConf = super.getPluginJobConf();
            String model = IoTDBWriterConfig.validateAndSetDefaults(taskConf);
            tableModel = "table".equals(model);
            insertBatchSize = taskConf.getInt(Key.BATCH_SIZE);
            taskPluginCollector = super.getTaskPluginCollector();
            if (tableModel) {
                tableConfig = IoTDBTableWriterConfig.from(taskConf);
                recordSchema = new IoTDBWriterRecordSchema.Contract(
                        tableConfig.columnNames, tableConfig.timeColumnPosition);
            } else {
                treeConfig = IoTDBTreeWriterConfig.from(taskConf);
                recordSchema = new IoTDBWriterRecordSchema.Contract(
                        resolveMeasurements(taskConf, treeConfig), taskConf.getInt(Key.TIME_COLUMN_POSITION));
            }

            try {
                if (tableModel) {
                    tableSession = openTableSession(taskConf);
                } else {
                    session = openTreeSession(taskConf);
                }
            } catch (IoTDBConnectionException | IllegalArgumentException e) {
                closeSessions();
                throw DataXException.asDataXException(IoTDBWriterErrorCode.CONNECTION_FAILED,
                        "Failed to open the IoTDB writer session.", e);
            }
        }

        @Override
        public void prepare() {
            // IoTDB会自动创建时间序列，无需提前创建；preSql 由 Job.prepare 统一执行。
        }

        @Override
        public void destroy() {
            closeSessions();
        }

        /**
         * 从RecordReceiver中读取数据，写入目标数据源。
         * @param lineReceiver 数据来自Reader和Writer之间的缓存队列。
         */
        @Override
        public void startWrite(RecordReceiver lineReceiver) {
            if (tableModel) {
                startWriteTable(lineReceiver);
                return;
            }

            // 往一个设备device中插入数据
            Record record;
            try {
                // 构建List，一个设备批量写入
                String device = taskConf.getString(Key.DEVICE);
                List<Long> timestamps = new ArrayList<>();
                List<List<String>> measurementsList = new ArrayList<>();
                List<List<Object>> valuesList = new ArrayList<>();
                List<List<TSDataType>> typesList = new ArrayList<>();
                List<String> measurements = resolveMeasurements(taskConf, treeConfig);

                // 获取Record记录，传输结束返回null
                int total = 0;      // 从上游收到的记录数
                int inserted = 0;   // 实际进入批次的记录数（不含脏数据）
                while ((record = lineReceiver.getFromReader()) != null) {
                    total++;
                    IoTDBWriterRecordSchema.Mapping mapping = recordSchema.resolve(record);
                    List<TSDataType> types = new ArrayList<>();
                    List<Object> values = new ArrayList<>();
                    try {
                        // 时间列是 record 中的一列，不进 types/values，因此可写测点数 = 列数 - 1。
                        // 与 measurements 不一致时 IoTDB 侧会抛 ArrayIndexOutOfBoundsException 或
                        // 静默丢弃尾部测点，因此在下发前就判成脏数据。
                        int expectedMeasurements = record.getColumnNumber() - 1;
                        if (measurements.size() != expectedMeasurements) {
                            throw new IllegalArgumentException("Expected " + measurements.size()
                                    + " measurement columns besides time, but received "
                                    + expectedMeasurements + ".");
                        }
                        Column timeColumn = record.getColumn(mapping.timeColumnIndex);
                        if (timeColumn == null || timeColumn.getRawData() == null) {
                            throw new IllegalArgumentException("The time column must not be null.");
                        }
                        Long timestamp = timeColumn.asLong();
                        for (int valueIndex = 0; valueIndex < measurements.size(); valueIndex++) {
                            Column col = record.getColumn(mapping.valueColumnIndexes[valueIndex]);
                            if (treeConfig != null) {
                                TSDataType type = treeConfig.columnTypes.get(valueIndex);
                                types.add(type);
                                values.add(IoTDBTableWriterRecordMapper.convert(col, type));
                                continue;
                            }
                            switch (col.getType()) {
                                case BOOL:
                                    types.add(TSDataType.BOOLEAN);
                                    values.add(col.asBoolean());
                                    break;
                                case INT:
                                    // DataX 当前没有任何 Column 子类返回 Type.INT（LongColumn 统一返回 LONG），
                                    // 这里按语义容错，不再直接强转 Integer（否则 BigInteger -> Integer 会 CCE）。
                                    types.add(TSDataType.INT32);
                                    values.add(col.asLong() == null ? null : col.asLong().intValue());
                                    break;
                                case LONG:
                                    types.add(TSDataType.INT64);
                                    values.add(col.asLong());
                                    break;
                                case DOUBLE:
                                    types.add(TSDataType.DOUBLE);
                                    values.add(col.asDouble());
                                    break;
                                case NULL:
                                    // IoTDB可以处理null
                                    types.add(null);
                                    values.add(null);
                                    break;
                                case STRING:
                                    types.add(TSDataType.STRING);
                                    values.add(col.asString());
                                    break;
                                case DATE:
                                    types.add(TSDataType.DATE);
                                    values.add(DataXDate.toLocalDate(col.asDate()));
                                    break;
                                case BAD:
                                default:
                                    throw new IllegalArgumentException("Unsupported DataX column type: " + col.getType());
                            }
                        }
                        // 只有完整转换成功的记录才进入批次，避免脏数据的半成品
                        // （types/values 只填了一半）跟着整批一起发给 IoTDB。
                        typesList.add(types);
                        valuesList.add(values);
                        timestamps.add(timestamp);
                        // Session 会就地删除 null 值对应的测点名，每条记录必须持有独立的测点列表，
                        // 否则同批其它记录（以及配置本身）的测点列表会被一起改掉。
                        measurementsList.add(new ArrayList<>(measurements));
                        inserted++;
                    } catch (RuntimeException e) {
                        LOG.warn("Skipped an IoTDB record that could not be converted: {}", e.getMessage());
                        taskPluginCollector.collectDirtyRecord(record, e);
                    }

                    // 批次边界只由已成功转换的记录数决定，脏数据不占位。
                    if (inserted != 0 && inserted % insertBatchSize == 0 && !timestamps.isEmpty()) {
                        session.insertRecordsOfOneDevice(device, timestamps, measurementsList, typesList, valuesList);
                        timestamps.clear();
                        measurementsList.clear();
                        typesList.clear();
                        valuesList.clear();
                    }
                }
                if (!timestamps.isEmpty()) {
                    session.insertRecordsOfOneDevice(device, timestamps, measurementsList, typesList, valuesList);
                }
                LOG.info("IoTDB tree write complete. total records: {}, inserted: {}, dirty: {}",
                        total, inserted, total - inserted);
            } catch (IoTDBConnectionException | StatementExecutionException e) {
                throw DataXException.asDataXException(IoTDBWriterErrorCode.WRITE_FAILED,
                        "Failed to insert IoTDB tree records.", e);
            }
        }

        private void startWriteTable(RecordReceiver recordReceiver) {
            List<Record> batch = new ArrayList<>(tableConfig.batchSize);
            int total = 0;
            int inserted = 0;
            try {
                Record record;
                while ((record = recordReceiver.getFromReader()) != null) {
                    total++;
                    batch.add(record);
                    if (batch.size() >= tableConfig.batchSize) {
                        inserted += flushTable(batch);
                        batch.clear();
                    }
                }
                if (!batch.isEmpty()) {
                    inserted += flushTable(batch);
                }
            } catch (IoTDBConnectionException | StatementExecutionException e) {
                throw DataXException.asDataXException(IoTDBWriterErrorCode.WRITE_FAILED,
                        "Failed to insert an IoTDB table tablet.", e);
            }
            LOG.info("IoTDB table write complete. total records: {}, inserted: {}, dirty: {}",
                    total, inserted, total - inserted);
        }

        private int flushTable(List<Record> records)
                throws IoTDBConnectionException, StatementExecutionException {
            Tablet tablet = IoTDBTableWriterRecordMapper.newTablet(tableConfig, records.size());
            int rowIndex = 0;
            for (Record record : records) {
                // 列名 metadata 与 writer schema 不一致属于配置错误，直接终止作业而不是逐条记脏数据。
                IoTDBWriterRecordSchema.Mapping mapping = recordSchema.resolve(record);
                try {
                    IoTDBTableWriterRecordMapper.append(record, tablet, tableConfig, rowIndex, mapping);
                    rowIndex++;
                } catch (RuntimeException e) {
                    LOG.warn("Skipped an IoTDB record that could not be converted: {}", e.getMessage());
                    taskPluginCollector.collectDirtyRecord(record, e);
                }
            }
            tablet.setRowSize(rowIndex);
            if (rowIndex > 0) {
                tableSession.insert(tablet);
            }
            return rowIndex;
        }

        private void closeSessions() {
            closeQuietly(session, tableSession, LOG);
            session = null;
            tableSession = null;
        }
    }

    private static Session openTreeSession(Configuration conf) throws IoTDBConnectionException {
        Session session = new Session.Builder()
                .host(conf.getString(Key.HOST))
                .port(conf.getInt(Key.PORT))
                .username(conf.getString(Key.USERNAME))
                .password(conf.getString(Key.PASSWORD))
                .version(Version.valueOf(conf.getString(Key.VERSION)))
                .build();
        session.open(false);
        return session;
    }

    private static ITableSession openTableSession(Configuration conf) throws IoTDBConnectionException {
        TableSessionBuilder builder = new TableSessionBuilder()
                .nodeUrls(Collections.singletonList(conf.getString(Key.HOST) + ":" + conf.getInt(Key.PORT)))
                .username(conf.getString(Key.USERNAME))
                .password(conf.getString(Key.PASSWORD))
                .queryTimeoutInMs(conf.getLong(Key.QUERY_TIMEOUT_MS));
        String database = conf.getString(Key.DATABASE);
        if (database != null && !database.trim().isEmpty()) {
            builder.database(database.trim());
        }
        return builder.build();
    }

    private static void closeQuietly(Session treeSession, ITableSession tableSession, Logger log) {
        try {
            if (tableSession != null) {
                tableSession.close();
            }
        } catch (IoTDBConnectionException e) {
            log.warn("Failed to close the IoTDB table session cleanly.", e);
        }
        try {
            if (treeSession != null) {
                treeSession.close();
            }
        } catch (IoTDBConnectionException e) {
            log.warn("Failed to close the IoTDB tree session cleanly.", e);
        }
    }
}
