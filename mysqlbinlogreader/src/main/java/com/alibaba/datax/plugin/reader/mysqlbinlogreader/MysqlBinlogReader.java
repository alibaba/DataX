package com.alibaba.datax.plugin.reader.mysqlbinlogreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.DriverLoader;
import com.alibaba.datax.plugin.rdbms.util.CredentialUtil;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.BinlogReaderConfig;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.ConnectionValidator;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.Constant;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.Key;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.convert.RowValueConverter;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.runtime.BinlogClientHolder;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.runtime.BinlogEventProcessor;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.runtime.BinlogFileSeeker;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.runtime.TxnBuffer;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.ColumnMeta;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.SchemaTracker;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.TableFilter;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.util.BinlogPosition;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import java.io.Serializable;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.SCHEMA_MISMATCH;

/**
 * mysqlbinlogreader：增量批读取器。
 * 每个 connection 伪装从库读 [start, end) 窗口的行变更；一 connection 一 Task。
 * 无 checkpoint：任务串接靠结束/心跳位点报告，调度方回填下次 start。
 */
public class MysqlBinlogReader extends Reader {

    public static class Job extends Reader.Job {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);

        private Configuration originalConfig;
        private BinlogReaderConfig readerConfig;
        private List<ConnectionValidator.Probe> probes;

        @Override
        public void init() {
            originalConfig = super.getPluginJobConf();
            DriverLoader.loadDriver(originalConfig, "mysql", "reader");

            // 凭据：本插件更严口径——外层直接报错；再走公共助手校验配套/物化
            BinlogReaderConfig.rejectRootCredentials(originalConfig);
            CredentialUtil.validateAndMaterialize(originalConfig);

            readerConfig = BinlogReaderConfig.parse(originalConfig);
            probes = ConnectionValidator.validateAll(readerConfig);

            // latest / timestamp 起点固化写回 connection（split 后 Task 用同一位点）
            for (int i = 0; i < probes.size(); i++) {
                ConnectionValidator.Probe probe = probes.get(i);
                originalConfig.set(String.format("connection[%d].serverId", i), probe.serverId);
                if (readerConfig.getConnections().get(i).getStartKind() == BinlogReaderConfig.StartKind.LATEST) {
                    originalConfig.set(String.format("connection[%d].startBinlogFile", i),
                            probe.latestPosition.getBinlogFile());
                    originalConfig.set(String.format("connection[%d].startBinlogPosition", i),
                            probe.latestPosition.getBinlogPosition());
                    LOG.info("connection[{}] 起点缺省 latest，固化位点：{}", i, probe.latestPosition);
                }
            }
        }

        @Override
        public void preCheck() {
            init();
        }

        @Override
        public List<Configuration> split(int adviceNumber) {
            int connCount = readerConfig.getConnections().size();
            if (adviceNumber < connCount) {
                LOG.warn("channel 建议配置为 {}（connection 数）；当前 adviceNumber={}，任务将排队执行.", connCount, adviceNumber);
            }
            // 一 connection 一 Task：clone 全局配置，connection 数组只保留自己
            List<Configuration> slices = new ArrayList<Configuration>();
            List<Configuration> conns = originalConfig.getListConfiguration(Key.CONNECTION);
            for (int i = 0; i < connCount; i++) {
                Configuration slice = originalConfig.clone();
                List<Object> single = new ArrayList<Object>();
                single.add(conns.get(i).getInternal());
                slice.set(Key.CONNECTION, single);
                slices.add(slice);
            }
            return slices;
        }

        @Override
        public void post() {
            // 汇总各 Task 上报的终点位点（调度串接口径）
            List<String> positions = super.getJobPluginCollector().getMessage(Constant.MSG_KEY_BINLOG_POSITION);
            if (positions != null && !positions.isEmpty()) {
                for (String p : positions) {
                    LOG.info("任务终点位点（回填下次 start）：{}", p);
                }
            }
        }

        @Override
        public void destroy() {
        }
    }

    public static class Task extends Reader.Task {
        private static final Logger LOG = LoggerFactory.getLogger(Task.class);

        private Configuration sliceConfig;
        private BinlogReaderConfig readerConfig;
        private BinlogReaderConfig.ConnSpec connSpec;
        private ConnectionValidator.Probe probe;
        private SchemaTracker tracker;
        private TableFilter filter;
        private BinlogEventProcessor processor;
        private BinlogClientHolder holder;
        private BlockingQueue<TxnBuffer> queue;
        private Thread readerThread;
        private volatile boolean taskStopped;

        @Override
        public void init() {
            sliceConfig = super.getPluginJobConf();
            DriverLoader.loadDriver(sliceConfig, "mysql", "reader");
            readerConfig = BinlogReaderConfig.parse(sliceConfig);
            connSpec = readerConfig.getConnections().get(0);
            probe = ConnectionValidator.validateAll(readerConfig).get(0);

            filter = new TableFilter(connSpec.getDatabasePatterns(), connSpec.getTablePatterns());
            tracker = new SchemaTracker(new JdbcSchemaFetcher());
            preloadSchemas();

            queue = new ArrayBlockingQueue<TxnBuffer>(readerConfig.getTransactionQueueCapacity());

            BinlogPosition catchUpMark = probe.latestPosition;
            String initialFile;
            long initialPos;
            switch (connSpec.getStartKind()) {
                case FILE_POS:
                case LATEST: // Job.init 已固化为 file+pos
                    initialFile = connSpec.getStartBinlogFile() != null
                            ? connSpec.getStartBinlogFile() : probe.latestPosition.getBinlogFile();
                    initialPos = connSpec.getStartBinlogPosition() != null
                            ? connSpec.getStartBinlogPosition() : probe.latestPosition.getBinlogPosition();
                    break;
                case GTID:
                    initialFile = probe.latestPosition.getBinlogFile();
                    initialPos = probe.latestPosition.getBinlogPosition();
                    break;
                case TIMESTAMP:
                default:
                    // dump 前定位：时间戳 → 目标 binlog 文件（binary 默认 / reverse 容忍 index 不一致）
                    BinlogFileSeeker.SeekResult seek = BinlogFileSeeker.seek(
                            probe.binlogFiles, connSpec.getStartTimestampMillis(),
                            Constant.SEEK_MODE_REVERSE.equals(connSpec.getSeekMode()),
                            BinlogFileSeeker.clientProbe(probe.host, probe.port,
                                    connSpec.getUsername(), connSpec.getPassword(),
                                    probe.serverId, readerConfig.getConnectTimeoutSeconds() * 1000L));
                    if (seek.isStartBeforeRetention()) {
                        LOG.warn("connection[{}] 时间起点 {} 早于最早保留 binlog 的首事件，起点前数据已清理，从最早可用文件继续.",
                                connSpec.getIndex(), connSpec.getStartTimestampMillis());
                    }
                    LOG.info("connection[{}] 时间起点定位：mode={}, probes={}, file={}",
                            connSpec.getIndex(), connSpec.getSeekMode(), seek.getProbeCount(), seek.getBinlogFile());
                    initialFile = seek.getBinlogFile();
                    initialPos = Constant.MIN_BINLOG_POSITION;
                    break;
            }
            processor = new BinlogEventProcessor(connSpec, readerConfig, filter, tracker, queue,
                    catchUpMark, initialFile, initialPos, probe.gtidMode);
            holder = new BinlogClientHolder(connSpec, readerConfig, probe, processor);
            if (connSpec.getStartKind() == BinlogReaderConfig.StartKind.TIMESTAMP) {
                holder.setTimestampStartFile(initialFile);
            }
        }

        private void preloadSchemas() {
            // 拉命中库的表清单（information_schema），逐表 preload
            Connection conn = DBUtil.getConnectionWithoutRetry(DataBaseType.MySql,
                    probe.jdbcUrl, connSpec.getUsername(), connSpec.getPassword());
            Statement stmt = null;
            ResultSet rs = null;
            try {
                stmt = conn.createStatement();
                rs = stmt.executeQuery("SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES "
                        + "WHERE TABLE_TYPE='BASE TABLE'");
                List<String[]> hit = new ArrayList<String[]>();
                while (rs.next()) {
                    String db = rs.getString(1);
                    String table = rs.getString(2);
                    if (filter.matchTable(db, table)) {
                        hit.add(new String[]{db, table});
                    }
                }
                for (String[] dbTable : hit) {
                    tracker.preload(dbTable[0], dbTable[1]);
                }
                LOG.info("正则命中 {} 张表.", hit.size());
                warnColumnTypeDrift(hit);
            } catch (java.sql.SQLException e) {
                throw DataXException.asDataXException(SCHEMA_MISMATCH, "预载表结构失败：" + e.getMessage(), e);
            } finally {
                DBUtil.closeDBResources(rs, stmt, conn);
            }
        }

        /**
         * 同名列类型漂移告警（init 一次性，不在运行期逐行打）：
         * 按「列名 → DATA_TYPE → 表清单」聚合，每个冲突列只打一条 WARN，列多也不会打爆日志。
         * 不失败：int/bigint 同族漂移安全；跨族（string vs long）由用户自行评估。
         */
        private void warnColumnTypeDrift(List<String[]> hitTables) {
            // columnName -> (dataType -> 表数)
            Map<String, Map<String, Integer>> byColumn = new java.util.LinkedHashMap<String, Map<String, Integer>>();
            for (String[] dbTable : hitTables) {
                SchemaTracker.TableSchema schema = tracker.get(dbTable[0], dbTable[1]);
                if (schema == null) {
                    continue;
                }
                for (ColumnMeta m : schema.getColumns()) {
                    Map<String, Integer> types = byColumn.get(m.getName().toLowerCase());
                    if (types == null) {
                        types = new java.util.LinkedHashMap<String, Integer>();
                        byColumn.put(m.getName().toLowerCase(), types);
                    }
                    Integer n = types.get(m.getDataType());
                    types.put(m.getDataType(), n == null ? 1 : n + 1);
                }
            }
            for (Map.Entry<String, Map<String, Integer>> e : byColumn.entrySet()) {
                if (e.getValue().size() > 1) {
                    LOG.warn("命中表的同名列 [{}] 类型不一致：{}（表数按类型计）. "
                            + "同一输出列将在不同类型间漂移，请确认下游 writer 可接受，或用 column 对象显式指定 type.",
                            e.getKey(), e.getValue());
                }
            }
        }

        @Override
        public void startRead(RecordSender recordSender) {
            readerThread = new Thread(holder::run, "binlog-reader-conn-" + connSpec.getIndex());
            readerThread.setDaemon(true);
            readerThread.start();

            RowValueConverter converter = new RowValueConverter();
            long lastHeartbeat = System.currentTimeMillis();
            try {
                while (!taskStopped) {
                    TxnBuffer txn = queue.poll(500, TimeUnit.MILLISECONDS);
                    long now = System.currentTimeMillis();
                    // 每轮都查追平静默（内部自判静默窗口），避免心跳周期粒度误收批写入间隙
                    processor.checkCatchUpIdle();
                    if (now - lastHeartbeat >= Constant.POSITION_HEARTBEAT_MILLIS) {
                        reportPosition(false);
                        lastHeartbeat = now;
                    }
                    if (txn == null) {
                        continue;
                    }
                    if (txn instanceof BinlogEventProcessor.Control) {
                        BinlogEventProcessor.Control control = (BinlogEventProcessor.Control) txn;
                        if (control.kind == BinlogEventProcessor.Control.Kind.ERROR) {
                            if (control.cause instanceof DataXException) {
                                throw (DataXException) control.cause;
                            }
                            throw DataXException.asDataXException(
                                    MysqlBinlogReaderErrorCode.EVENT_DESERIALIZE_ERROR, "读取失败.", control.cause);
                        }
                        break; // END
                    }
                    emitTxn(txn, recordSender, converter);
                }
                recordSender.flush();
                recordSender.terminate();
                reportPosition(true);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                holder.shutdown();
                joinReader();
            }
        }

        private void emitTxn(TxnBuffer txn, RecordSender sender, RowValueConverter converter) {
            for (TxnBuffer.LogicalRow row : txn.getRows()) {
                SchemaTracker.TableSchema schema = tracker.get(row.getDatabase(), row.getTable());
                if (schema == null) {
                    throw DataXException.asDataXException(SCHEMA_MISMATCH, String.format(
                            "输出时找不到表结构 [%s.%s].", row.getDatabase(), row.getTable()));
                }
                TableMapEventData tm = processor.tableMap(row.getTableId());
                Record record = sender.createRecord();
                List<ColumnMeta> columns = schema.getColumns();

                int businessCount = 0;
                int businessNulls = 0;
                for (BinlogReaderConfig.ColumnSpec spec : readerConfig.getColumns()) {
                    if (spec.isMeta()) {
                        record.addColumn(metaColumn(spec.getName(), row, txn));
                    } else {
                        businessCount++;
                        int idx = schema.indexOf(spec.getName());
                        if (idx < 0) {
                            // 投影列在该表不存在（异构分表/中途 DROP）：null + 首次 WARN（按表×列去重，不打爆日志）
                            warnMissingColumnOnce(row.getDatabase(), row.getTable(), spec.getName());
                            record.addColumn(new StringColumn((String) null));
                            businessNulls++;
                        } else {
                            Column c = convertBusiness(columns, idx, row, tm, converter,
                                    spec.getType(), spec.getFormat());
                            if (c.getRawData() == null) {
                                businessNulls++;
                            }
                            record.addColumn(c);
                        }
                    }
                }
                // 业务列全 null：大概率列名配错/表选错，静默输出会污染下游 → 直接失败（用户裁决）
                if (businessCount > 0 && businessNulls == businessCount) {
                    throw DataXException.asDataXException(SCHEMA_MISMATCH, String.format(
                            "表 [%s.%s] 的一行变更（op=%s, 位点=%s:%d）所有业务投影列均为 null："
                                    + "请检查 column 列名是否拼写错误、正则是否选错表.",
                            row.getDatabase(), row.getTable(), row.getOp(),
                            txn.getEndBinlogFile(), row.getEventEndPosition()));
                }
                sender.sendToWriter(record);
            }
        }

        /** 缺列 WARN 去重：每（表,列）只打一次，异构分表高频缺列不打爆日志。 */
        private final java.util.Set<String> warnedMissingColumns = new java.util.HashSet<String>();

        private void warnMissingColumnOnce(String db, String table, String column) {
            String key = db + "." + table + "#" + column;
            if (warnedMissingColumns.add(key)) {
                LOG.warn("投影列 [{}] 在表 [{}.{}] 中不存在（异构分表或中途 DROP），该列输出 null（本表本列仅提示一次）.",
                        column, db, table);
            }
        }

        private Column convertBusiness(List<ColumnMeta> columns, int idx, TxnBuffer.LogicalRow row,
                                       TableMapEventData tm, RowValueConverter converter,
                                       String forcedType, String format) {
            ColumnMeta meta = columns.get(idx);
            Serializable value = idx < row.getValues().length ? row.getValues()[idx] : null;
            int typeCode = tm.getColumnTypes()[idx];
            int code = typeCode & 0xFF;
            String[] enumSet = null;
            int bitLen = 1;
            if (code == com.github.shyiko.mysql.binlog.event.deserialization.ColumnType.ENUM.getCode()) {
                enumSet = BinlogEventProcessor.enumSetValues(tm, idx, false);
            } else if (code == com.github.shyiko.mysql.binlog.event.deserialization.ColumnType.SET.getCode()) {
                enumSet = BinlogEventProcessor.enumSetValues(tm, idx, true);
            } else if (code == com.github.shyiko.mysql.binlog.event.deserialization.ColumnType.BIT.getCode()) {
                bitLen = BinlogEventProcessor.bitLength(tm, idx);
            }
            Column column = converter.convert(typeCode, meta, value, enumSet, bitLen);
            if (forcedType == null) {
                return column;
            }
            return castColumn(column, forcedType, format, converter, meta);
        }

        /** 用户列对象显式 type 的强转（ColumnCast 风格）；失败即任务失败，不走脏数据。 */
        private Column castColumn(Column column, String type, String format,
                                  RowValueConverter converter, ColumnMeta meta) {
            if (column.getRawData() == null) {
                return column;
            }
            try {
                switch (type) {
                    case "string":
                        if (column instanceof DateColumn && format != null) {
                            return new StringColumn(converter.formatDate(column.asDate(), format));
                        }
                        return new StringColumn(column.asString());
                    case "long":
                        return new LongColumn(column.asLong());
                    case "double":
                        return new com.alibaba.datax.common.element.DoubleColumn(column.asDouble());
                    case "boolean":
                        return new com.alibaba.datax.common.element.BoolColumn(column.asBoolean());
                    case "bytes":
                        return new com.alibaba.datax.common.element.BytesColumn(column.asBytes());
                    case "date":
                        return new DateColumn(column.asDate());
                    default:
                        return column;
                }
            } catch (Exception e) {
                throw DataXException.asDataXException(MysqlBinlogReaderErrorCode.EVENT_DESERIALIZE_ERROR,
                        String.format("列 [%s] 强转 %s 失败：%s", meta.getName(), type, e.getMessage()), e);
            }
        }

        private Column metaColumn(String name, TxnBuffer.LogicalRow row, TxnBuffer txn) {
            switch (name) {
                case Constant.META_DB:
                    return new StringColumn(row.getDatabase());
                case Constant.META_TABLE:
                    return new StringColumn(row.getTable());
                case Constant.META_OP:
                    return new StringColumn(row.getOp());
                case Constant.META_EVENT_TIME:
                    return new LongColumn(txn.getTimestampMillis());
                case Constant.META_GTID:
                    return new StringColumn(txn.getGtid());
                case Constant.META_BINLOG_FILE:
                    return new StringColumn(txn.getEndBinlogFile());
                case Constant.META_BINLOG_POS:
                    return new LongColumn(row.getEventEndPosition());
                case Constant.META_SERVER_ID:
                    return new LongColumn(probe.instanceServerId);
                default:
                    throw DataXException.asDataXException(SCHEMA_MISMATCH, "未知元数据列：" + name);
            }
        }

        private void reportPosition(boolean finalReport) {
            BinlogPosition p = processor.getCommittedPosition();
            if (p == null) {
                return;
            }
            if (finalReport) {
                super.getTaskPluginCollector().collectMessage(Constant.MSG_KEY_BINLOG_POSITION, p.toJson());
                LOG.info("connection[{}] 终点位点：{}", connSpec.getIndex(), p);
            } else {
                LOG.info("connection[{}] 位点心跳：{}", connSpec.getIndex(), p);
            }
        }

        private void joinReader() {
            if (readerThread != null) {
                try {
                    readerThread.join(10_000L);
                    if (readerThread.isAlive()) {
                        LOG.warn("binlog 读线程 10s 内未退出，放弃等待.");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        @Override
        public void post() {
        }

        @Override
        public void destroy() {
            taskStopped = true;
            if (holder != null) {
                holder.shutdown();
            }
            joinReader();
        }

        /** information_schema 列定义拉取。 */
        private class JdbcSchemaFetcher implements SchemaTracker.SchemaFetcher {
            @Override
            public List<ColumnMeta> fetchColumns(String database, String table) {
                Connection conn = DBUtil.getConnectionWithoutRetry(DataBaseType.MySql,
                        probe.jdbcUrl, connSpec.getUsername(), connSpec.getPassword());
                java.sql.PreparedStatement pstmt = null;
                ResultSet rs = null;
                try {
                    pstmt = conn.prepareStatement(
                            "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, CHARACTER_SET_NAME, COLUMN_KEY "
                                    + "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? "
                                    + "ORDER BY ORDINAL_POSITION");
                    pstmt.setString(1, database);
                    pstmt.setString(2, table);
                    rs = pstmt.executeQuery();
                    List<ColumnMeta> columns = new ArrayList<ColumnMeta>();
                    while (rs.next()) {
                        columns.add(new ColumnMeta(rs.getString(1), rs.getString(2), rs.getString(3),
                                rs.getString(4), "PRI".equalsIgnoreCase(rs.getString(5))));
                    }
                    return columns.isEmpty() ? null : columns;
                } catch (java.sql.SQLException e) {
                    throw DataXException.asDataXException(SCHEMA_MISMATCH, String.format(
                            "拉取表 [%s.%s] 列定义失败：%s", database, table, e.getMessage()), e);
                } finally {
                    DBUtil.closeDBResources(rs, pstmt, conn);
                }
            }
        }
    }
}