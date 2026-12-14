package com.alibaba.datax.plugin.reader.iotdbreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.util.Configuration;
import org.apache.iotdb.isession.ITableSession;
import org.apache.iotdb.isession.SessionDataSet;
import org.apache.iotdb.isession.util.Version;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.session.Session;
import org.apache.iotdb.session.TableSessionBuilder;
import org.apache.tsfile.read.common.RowRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class IoTDBReader extends Reader {

    public static class Job extends Reader.Job {
        private Configuration jobConf;

        @Override
        public void init() {
            jobConf = super.getPluginJobConf();
            IoTDBReaderConfig.validateAndSetDefaults(jobConf);
        }

        @Override
        public List<Configuration> split(int adviceNumber) {
            List<String> queries = IoTDBReaderConfig.queries(jobConf);
            List<Configuration> result = new ArrayList<>(queries.size());
            for (String query : queries) {
                Configuration taskConf = jobConf.clone();
                if (taskConf.get(Key.QUERY_SQLS) != null) {
                    taskConf.remove(Key.QUERY_SQLS);
                }
                taskConf.set(Key.QUERY_SQL, query);
                result.add(taskConf);
            }
            return result;
        }

        @Override
        public void destroy() {
        }
    }

    public static class Task extends Reader.Task {
        private static final Logger LOG = LoggerFactory.getLogger(Task.class);

        private Configuration taskConf;
        private Session treeSession;
        private ITableSession tableSession;
        private String querySql;
        private boolean tableModel;
        private int timeColumnPosition;
        private long queryTimeoutMs;

        @Override
        public void init() {
            taskConf = super.getPluginJobConf();
            IoTDBReaderConfig.validateAndSetDefaults(taskConf);
            querySql = taskConf.getString(Key.QUERY_SQL);
            tableModel = "table".equals(taskConf.getString(Key.MODEL));
            timeColumnPosition = taskConf.getInt(Key.TIME_COLUMN_POSITION);
            queryTimeoutMs = taskConf.getLong(Key.QUERY_TIMEOUT_MS);

            try {
                if (tableModel) {
                    TableSessionBuilder builder = new TableSessionBuilder()
                            .nodeUrls(Collections.singletonList(
                                    taskConf.getString(Key.HOST) + ":" + taskConf.getInt(Key.PORT)))
                            .username(taskConf.getString(Key.USERNAME))
                            .password(taskConf.getString(Key.PASSWORD))
                            .fetchSize(taskConf.getInt(Key.FETCH_SIZE))
                            .queryTimeoutInMs(queryTimeoutMs);
                    String database = taskConf.getString(Key.DATABASE);
                    if (database != null && !database.trim().isEmpty()) {
                        builder.database(database.trim());
                    }
                    tableSession = builder.build();
                } else {
                    treeSession = new Session.Builder()
                            .host(taskConf.getString(Key.HOST))
                            .port(taskConf.getInt(Key.PORT))
                            .username(taskConf.getString(Key.USERNAME))
                            .password(taskConf.getString(Key.PASSWORD))
                            .version(Version.valueOf(taskConf.getString(Key.VERSION)))
                            .build();
                    treeSession.open(false);
                    treeSession.setFetchSize(taskConf.getInt(Key.FETCH_SIZE));
                }
            } catch (IoTDBConnectionException | IllegalArgumentException e) {
                closeSessions();
                throw DataXException.asDataXException(IoTDBReaderErrorCode.CONNECTION_FAILED,
                        "Failed to open the IoTDB reader session.", e);
            }
        }

        @Override
        public void startRead(RecordSender recordSender) {
            SessionDataSet dataSet = null;
            try {
                dataSet = tableModel
                        ? tableSession.executeQueryStatement(querySql, queryTimeoutMs)
                        : treeSession.executeQueryStatement(querySql, queryTimeoutMs);
                List<String> columnNames = dataSet.getColumnNames();
                List<String> columnTypes = dataSet.getColumnTypes();
                Map<String, String> schemaMetadata = null;
                while (dataSet.hasNext()) {
                    RowRecord row = dataSet.next();
                    Record record = recordSender.createRecord();
                    try {
                        IoTDBReaderRecordMapper.append(row, record, columnNames, columnTypes,
                                timeColumnPosition);
                        if (schemaMetadata == null) {
                            List<String> outputNames = IoTDBReaderRecordMapper.outputColumnNames(
                                    columnNames, row.getFields().size(), timeColumnPosition);
                            if (!tableModel) {
                                outputNames = IoTDBReaderRecordMapper.stripTreeDevicePrefix(outputNames,
                                        taskConf.getString(Key.DEVICE));
                            }
                            if (outputNames.size() == record.getColumnNumber()) {
                                schemaMetadata = IoTDBReaderRecordMapper.columnNamesMetadata(outputNames);
                            } else {
                                LOG.warn("Cannot derive IoTDB output column names ({} names for {} columns); "
                                                + "the writer will fall back to positional mapping.",
                                        outputNames.size(), record.getColumnNumber());
                            }
                        }
                        if (schemaMetadata != null) {
                            record.setMeta(schemaMetadata);
                        }
                        recordSender.sendToWriter(record);
                    } catch (DataXException e) {
                        // 作业取消时 sendToWriter 抛 SHUT_DOWN_TASK，必须向上传播，不能记成脏数据继续拉取。
                        throw e;
                    } catch (RuntimeException e) {
                        super.getTaskPluginCollector().collectDirtyRecord(record, e);
                        LOG.warn("Skipped an IoTDB row that could not be converted to a DataX record.", e);
                    }
                }
            } catch (IoTDBConnectionException | StatementExecutionException e) {
                throw DataXException.asDataXException(IoTDBReaderErrorCode.CONNECTION_FAILED,
                        "IoTDB query failed.", e);
            } finally {
                closeDataSet(dataSet);
            }
        }

        @Override
        public void destroy() {
            closeSessions();
        }

        private void closeDataSet(SessionDataSet dataSet) {
            if (dataSet == null) {
                return;
            }
            try {
                dataSet.close();
            } catch (IoTDBConnectionException | StatementExecutionException e) {
                LOG.warn("Failed to close the IoTDB query result cleanly.", e);
            }
        }

        private void closeSessions() {
            try {
                if (tableSession != null) {
                    tableSession.close();
                    tableSession = null;
                }
                if (treeSession != null) {
                    treeSession.close();
                    treeSession = null;
                }
            } catch (IoTDBConnectionException e) {
                LOG.warn("Failed to close the IoTDB reader session cleanly.", e);
            }
        }
    }
}
