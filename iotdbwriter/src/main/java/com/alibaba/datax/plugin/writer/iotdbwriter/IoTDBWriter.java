package com.alibaba.datax.plugin.writer.iotdbwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import org.apache.iotdb.isession.util.Version;
import org.apache.iotdb.rpc.IoTDBConnectionException;
import org.apache.iotdb.rpc.StatementExecutionException;
import org.apache.iotdb.session.Session;
import org.apache.tsfile.enums.TSDataType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDate;
import java.time.ZoneId;
import java.util.Date;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class IoTDBWriter extends Writer {

    public static class Job extends Writer.Job {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);
        private Configuration jobConf;

        @Override
        public void init() {
            this.jobConf = super.getPluginJobConf();
            // 检查各种参数是否正确
            String username = this.jobConf.getString(Key.USERNAME);
            if (username == null || username.isEmpty()) {
                throw DataXException.asDataXException(IoTDBWriterErrorCode.REQUIRED_VALUE, "The parameter [" + Key.USERNAME + "] is not set.");
            }
            String password = this.jobConf.getString(Key.PASSWORD);
            if (password == null || password.isEmpty()) {
                throw DataXException.asDataXException(IoTDBWriterErrorCode.REQUIRED_VALUE, "The parameter [" + Key.PASSWORD + "] is not set.");
            }
            String host = this.jobConf.getString(Key.HOST);
            if (host == null || host.isEmpty()) {
                throw DataXException.asDataXException(IoTDBWriterErrorCode.REQUIRED_VALUE, "The parameter [" + Key.HOST + "] is not set.");
            }
            String port = this.jobConf.getString(Key.PORT);
            if (port == null || port.isEmpty()) {
                throw DataXException.asDataXException(IoTDBWriterErrorCode.REQUIRED_VALUE, "The parameter [" + Key.PORT + "] is not set.");
            }
            // 还有一部分参数没检查，没必要了。
        }

        @Override
        public void prepare(){
            // 写入前准备，IOTDB不需要提前创建表。
        }

        @Override
        public List<Configuration> split(int mandatoryNumber) {
            List<Configuration> configs = new ArrayList<>();
            // 根据源端划分多个task，每个写task对应一个读task，并行插入下放到session批次处理。
            for (int i = 0; i < mandatoryNumber; i++) {
                Configuration clone = this.jobConf.clone();
                configs.add(clone);
            }
            // LOG.info("configs: {}", configs);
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

        // 是否在插入前删除已有的时间序列，为""表示不执行
        // private String deleteBeforeInsert;

        // 插入批次大小
        private int insertBatchSize;

        // IoTDB中的时间列插入的位置，默认为0，即第一列。
        private int timeColumnPosition;

        // 处理脏数据
        private TaskPluginCollector taskPluginCollector;

        // 预先执行的SQL语句
        private List<String> preSqls;


        @Override
        public void init() {
            // 获取与本Task相关的配置，是Job的split方法返回的配置列表中的其中一个。
            this.taskConf = super.getPluginJobConf();

            // session init
            session =
                    new Session.Builder()
                            .host(taskConf.getString(Key.HOST))
                            .port(taskConf.getInt(Key.PORT))
                            .username(taskConf.getString(Key.USERNAME))
                            .password(taskConf.getString(Key.PASSWORD))
                            .version(Version.valueOf(taskConf.getString(Key.VERSION)))
                            .build();
            // open session, close RPCCompression
            try {
                session.open(false);
            } catch (IoTDBConnectionException e) {
                throw new RuntimeException(e);
            }

            // 获取参数，否则默认值
            insertBatchSize = (taskConf.getInt(Key.BATCH_SIZE) == null) ? 1000 : taskConf.getInt(Key.BATCH_SIZE);
            timeColumnPosition = (taskConf.getInt(Key.TIME_COLUMN_POSITION) == null) ? 0 : taskConf.getInt(Key.TIME_COLUMN_POSITION);
            preSqls = (taskConf.getList(Key.PRE_SQL, String.class) == null) ? new ArrayList<>() : taskConf.getList(Key.PRE_SQL, String.class);
            taskPluginCollector = super.getTaskPluginCollector();
        }

        @Override
        public void prepare() {
            if (preSqls.size() != 0){
                for (String sql : preSqls) {
                    try {
                        session.executeNonQueryStatement(sql);

                    } catch (IoTDBConnectionException | StatementExecutionException e) {
                        throw new RuntimeException(e);
                    }
                }
                LOG.info("=======Complated preSqls=======");
            }

            // IoTDB会自动创建时间序列，无需提前创建
        }

        @Override
        public void destroy() {
            try {
                if (session != null){
                    session.close();
                }
            } catch (IoTDBConnectionException e) {
                LOG.info(e.getMessage());
            }
        }

        /**
         * IoTDB 的 DATE 列在 session 层只接受 {@link java.time.LocalDate}：
         * 直接下发 {@link java.util.Date} 会在 {@code TSDataType.DATE} 的序列化处抛
         * {@code ClassCastException: java.util.Date cannot be cast to java.time.LocalDate}。
         * 这里按 JVM 默认时区把 DataX 的 DATE 列（epoch millis）折算成日期部分。
         */
        private static LocalDate toLocalDate(Date date) {
            if (date == null) {
                return null;
            }
            return date.toInstant().atZone(ZoneId.systemDefault()).toLocalDate();
        }

        /**
         * 从RecordReceiver中读取数据，写入目标数据源。
         * @param lineReceiver 数据来自Reader和Writer之间的缓存队列。
         */
        @Override
        public void startWrite(RecordReceiver lineReceiver) {
            // 往一个设备device中插入数据
            Record record = null;
            try{
                // 构建List，一个设备批量写入
                String device = taskConf.getString(Key.DEVICE);
                List<Long> timestamps = new ArrayList<>();
                List<List<String>> measurementsList = new ArrayList<>();
                List<List<Object>> valuesList = new ArrayList<>();
                List<List<TSDataType>> typesList = new ArrayList<>();

                // 获取Record记录，传输结束返回null
                int total = 0;      // 从上游收到的记录数
                int inserted = 0;   // 实际进入批次的记录数（不含脏数据）
                while ((record = lineReceiver.getFromReader()) != null) {
                    total++;
                    // 处理测点（每条记录需要一份独立的 list，避免与批次共用同一个引用）
                    List<String> measurements = taskConf.getList(Key.MEASUREMENTS, String.class);
                    // 处理类型和值
                    List<TSDataType> types = new ArrayList<>();
                    List<Object> values = new ArrayList<>();
                    try{
                        // 时间列是 record 中的一列，不进 types/values，因此可写测点数 = 列数 - 1。
                        // 与 measurements 不一致时 IoTDB 侧会抛 ArrayIndexOutOfBoundsException 或
                        // 静默丢弃尾部测点，因此在下发前就判成脏数据。
                        int expectedMeasurements = record.getColumnNumber() - 1;
                        if (measurements == null || measurements.size() != expectedMeasurements) {
                            throw new IllegalArgumentException(
                                    "measurements 数量(" + (measurements == null ? 0 : measurements.size())
                                            + ") 与 Record 去掉时间列后的列数(" + expectedMeasurements + ") 不一致");
                        }
                        Object timestamp = record.getColumn(timeColumnPosition).asLong();
                        if (timestamp == null) {
                            throw new IllegalArgumentException("时间列为空，无法写入 IoTDB");
                        }
                        for (int i = 0; i < record.getColumnNumber(); i++) {
                            if (i == timeColumnPosition){
                                continue;  // 跳过时间列
                            }
                            Column col = record.getColumn(i);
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
                                    values.add(toLocalDate(col.asDate()));
                                    break;
                                case BAD:
                                default:
                                    throw new RuntimeException("unsupported type:" + col.getType());
                            }
                        }
                        typesList.add(types);
                        valuesList.add(values);
                        // 只有完整转换成功的记录才进入批次，避免脏数据的半成品
                        // （types/values 只填了一半）跟着整批一起发给 IoTDB。
                        timestamps.add((Long) timestamp);
                        measurementsList.add(measurements);
                        inserted++;
                    }catch (RuntimeException e){
                        LOG.info(e.getMessage());
                        taskPluginCollector.collectDirtyRecord(record, e);
                    }

                    // 批次边界只由已成功转换的记录数决定，脏数据不占位。
                    if (inserted != 0 && inserted % insertBatchSize == 0) {
                        session.insertRecordsOfOneDevice(device, timestamps, measurementsList, typesList, valuesList);
                        timestamps.clear();
                        measurementsList.clear();
                        typesList.clear();
                        valuesList.clear();
                    }
                }
                if (!timestamps.isEmpty()){
                    session.insertRecordsOfOneDevice(device, timestamps, measurementsList, typesList, valuesList);
                }
                LOG.info("========= task all data inserted, total record: " + total
                        + ", inserted: " + inserted + ", dirty: " + (total - inserted));
            }catch (IoTDBConnectionException | StatementExecutionException e) {
                throw new RuntimeException(e);
            }
        }
    }
}
