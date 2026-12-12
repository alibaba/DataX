package com.alibaba.datax.plugin.reader.mysqlbinlogreader.runtime;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.BinlogReaderConfig;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.Constant;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.DdlApplier;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.SchemaTracker;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.TableFilter;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.util.BinlogPosition;
import com.github.shyiko.mysql.binlog.GtidSet;
import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.PreviousGtidSetEventData;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.event.TransactionPayloadEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import java.io.Serializable;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.EVENT_DESERIALIZE_ERROR;
import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.POSITION_ERROR;

/**
 * 事件状态机（技术方案 §3.2）：读线程回调 onEvent，只做解析/过滤/缓冲；
 * 已提交事务经有界队列交主线程写 RecordSender。
 *
 * <p>控制协议：queue 元素 = TxnBuffer（数据）或 CONTROL（STOP/ERROR，volatile 单例字段配合）。
 * 为简化并发，控制消息用特殊 TxnBuffer 子类实例标记。
 */
public final class BinlogEventProcessor {

    private static final Logger LOG = LoggerFactory.getLogger(BinlogEventProcessor.class);

    /** 队列控制哨兵。 */
    public static final class Control extends TxnBuffer {
        public enum Kind { END, ERROR }
        public final Kind kind;
        public final Throwable cause;
        Control(Kind kind, Throwable cause) {
            this.kind = kind;
            this.cause = cause;
        }
    }

    private final BinlogReaderConfig.ConnSpec spec;
    private final BinlogReaderConfig config;
    private final TableFilter filter;
    private final SchemaTracker tracker;
    private final DdlApplier ddlApplier;
    private final java.util.concurrent.BlockingQueue<TxnBuffer> queue;

    // ── 读线程私有状态（无需同步） ──
    private String currentFile;
    private long currentPosition;
    private String executedGtidSet = "";
    private GtidSet endGtid;          // end 三型之一
    private boolean gtidMode;

    private TxnBuffer currentTxn;
    private String currentGtid = "";
    private long currentTxnTs;
    private boolean skipTxn;          // ts < startTimestampMillis 的整事务跳过
    private boolean txnOpen;          // 收到过事务头（GTID/BEGIN）——file+pos 起点边界校验
    private boolean sawTxnHeader;     // 首个行事件前是否有事务头

    // TABLE_MAP 缓存（tableId → 事件），行事件用它拿类型码/metadata
    private final java.util.Map<Long, TableMapEventData> tableMaps = new java.util.HashMap<Long, TableMapEventData>();

    private volatile boolean stopped;
    /** finishEnd 是否已投递过 END（commitTxn 与 checkCatchUpIdle 可能都触发）。 */
    private boolean endDelivered;
    /** 已提交（入队）事务的终点位点：重连起点与心跳上报。 */
    private volatile BinlogPosition committedPosition;
    /** init 记录的实例最新位点（stopWhenCatchUp 判定）。 */
    private final BinlogPosition catchUpMark;
    private volatile long lastRealEventMillis = System.currentTimeMillis();

    public BinlogEventProcessor(BinlogReaderConfig.ConnSpec spec, BinlogReaderConfig config,
                                TableFilter filter, SchemaTracker tracker,
                                java.util.concurrent.BlockingQueue<TxnBuffer> queue,
                                BinlogPosition catchUpMark, String initialFile, long initialPosition,
                                boolean gtidMode) {
        this.spec = spec;
        this.config = config;
        this.filter = filter;
        this.tracker = tracker;
        this.ddlApplier = new DdlApplier(tracker, filter);
        this.queue = queue;
        this.catchUpMark = catchUpMark;
        this.currentFile = initialFile;
        this.currentPosition = initialPosition;
        this.gtidMode = gtidMode;
        if (spec.getEndGtidSet() != null) {
            this.endGtid = new GtidSet(spec.getEndGtidSet());
        }
    }

    public BinlogPosition getCommittedPosition() {
        return committedPosition;
    }

    public boolean isStopped() {
        return stopped;
    }

    /** 主动停止（destroy/框架 kill）。 */
    public void stop() {
        stopped = true;
        offerControl(new Control(Control.Kind.END, null));
    }

    /** 读线程入口。异常统一转 ERROR 哨兵，不吞。 */
    public void onEvent(Event event) {
        if (stopped) {
            return;
        }
        try {
            dispatch(event);
        } catch (DataXException e) {
            fail(e);
        } catch (Exception e) {
            fail(DataXException.asDataXException(EVENT_DESERIALIZE_ERROR,
                    String.format("事件处理失败（type=%s, file=%s, pos=%d）：%s",
                            event.getHeader() == null ? "?" : event.getHeader().getEventType(),
                            currentFile, currentPosition, e.getMessage()), e));
        }
    }

    /** 反序列化失败（LifecycleListener 回调）：直接 ERROR，不静默跳过。 */
    public void onDeserializationFailure(Exception e) {
        if (!stopped) {
            fail(DataXException.asDataXException(EVENT_DESERIALIZE_ERROR,
                    String.format("事件反序列化失败（file=%s, pos=%d）：%s", currentFile, currentPosition, e.getMessage()), e));
        }
    }

    private void dispatch(Event event) {
        EventData data = event.getData();
        // binlog_transaction_compression=ON：TRANSACTION_PAYLOAD 展开为内部事件逐个处理
        if (data instanceof TransactionPayloadEventData) {
            for (Event inner : ((TransactionPayloadEventData) data).getUncompressedEvents()) {
                dispatch(inner);
                if (stopped) {
                    return;
                }
            }
            advancePosition(event);
            return;
        }

        EventHeaderV4 header = event.getHeader() instanceof EventHeaderV4 ? (EventHeaderV4) event.getHeader() : null;
        EventType type = header == null ? null : header.getEventType();
        if (type == null) {
            return;
        }
        if (type != EventType.HEARTBEAT) {
            lastRealEventMillis = System.currentTimeMillis();
        }

        switch (type) {
            case ROTATE: {
                RotateEventData rotate = (RotateEventData) data;
                currentFile = rotate.getBinlogFilename();
                currentPosition = rotate.getBinlogPosition();
                // 服务端 artificial rotate（nextPosition=0）不改真实位点
                return;
            }
            case FORMAT_DESCRIPTION:
            case PREVIOUS_GTIDS: {
                if (data instanceof PreviousGtidSetEventData) {
                    executedGtidSet = ((PreviousGtidSetEventData) data).getGtidSet();
                }
                advancePosition(event);
                return;
            }
            case GTID: {
                GtidEventData gtid = (GtidEventData) data;
                beginTxn(gtid.getGtid(), headerTsMillis(header));
                advancePosition(event);
                return;
            }
            case ANONYMOUS_GTID: {
                beginTxn("", headerTsMillis(header));
                advancePosition(event);
                return;
            }
            case QUERY: {
                QueryEventData query = (QueryEventData) data;
                String sql = query.getSql() == null ? "" : query.getSql().trim();
                if ("BEGIN".equalsIgnoreCase(sql)) {
                    if (!txnOpen) {
                        beginTxn(currentGtid, headerTsMillis(header));
                    }
                } else if ("COMMIT".equalsIgnoreCase(sql)) {
                    commitTxn(headerTsMillis(header), header);
                } else {
                    // DDL / 其他语句：内部跟踪结构，不产行
                    ddlApplier.apply(query.getDatabase(), sql);
                }
                advancePosition(event);
                return;
            }
            case TABLE_MAP: {
                TableMapEventData tm = (TableMapEventData) data;
                tableMaps.put(tm.getTableId(), tm);
                if (filter.matchTable(tm.getDatabase(), tm.getTable()) && !skipTxn) {
                    tracker.onTableMap(tm.getTableId(), tm.getDatabase(), tm.getTable(), tm.getColumnTypes().length);
                }
                advancePosition(event);
                return;
            }
            case XID: {
                commitTxn(currentTxnTs, header);
                advancePosition(event);
                return;
            }
            case HEARTBEAT:
                return;
            case MARIADB_GTID:
            case MARIADB_GTID_LIST:
                throw DataXException.asDataXException(EVENT_DESERIALIZE_ERROR,
                        "收到 MariaDB GTID 事件：本插件仅支持 MySQL 5.7/8.0.");
            case PARTIAL_UPDATE_ROWS_EVENT:
                throw DataXException.asDataXException(EVENT_DESERIALIZE_ERROR,
                        "收到 PARTIAL_UPDATE_ROWS 事件（binlog_row_value_options=PARTIAL_JSON）：v1 不支持 JSON 局部更新.");
            default:
                break;
        }

        if (EventType.isWrite(type) || EventType.isUpdate(type) || EventType.isDelete(type)) {
            handleRows(type, data, header);
        }
        advancePosition(event);
    }

    private void beginTxn(String gtid, long tsMillis) {
        currentTxn = new TxnBuffer();
        currentGtid = gtid == null ? "" : gtid;
        currentTxnTs = tsMillis;
        currentTxn.setGtid(currentGtid);
        currentTxn.setTimestampMillis(tsMillis);
        skipTxn = spec.getStartTimestampMillis() != null && tsMillis < spec.getStartTimestampMillis();
        txnOpen = true;
        sawTxnHeader = true;
    }

    private void handleRows(EventType type, EventData data, EventHeaderV4 header) {
        long tableId;
        BitSet includedBefore = null;
        BitSet included;
        List<?> rows;
        if (EventType.isWrite(type)) {
            WriteRowsEventData w = (WriteRowsEventData) data;
            tableId = w.getTableId();
            included = w.getIncludedColumns();
            rows = w.getRows();
        } else if (EventType.isUpdate(type)) {
            UpdateRowsEventData u = (UpdateRowsEventData) data;
            tableId = u.getTableId();
            includedBefore = u.getIncludedColumnsBeforeUpdate();
            included = u.getIncludedColumns();
            rows = u.getRows();
        } else {
            DeleteRowsEventData d = (DeleteRowsEventData) data;
            tableId = d.getTableId();
            included = d.getIncludedColumns();
            rows = d.getRows();
        }

        TableMapEventData tm = tableMaps.get(tableId);
        if (tm == null) {
            throw DataXException.asDataXException(EVENT_DESERIALIZE_ERROR, String.format(
                    "行事件缺少 TABLE_MAP（tableId=%d, file=%s, pos=%d）.", tableId, currentFile, currentPosition));
        }
        // file+pos 起点若落在事务中间：首个行事件前无事务头 → 失败（不静默错切）
        if (!sawTxnHeader && spec.getStartKind() == BinlogReaderConfig.StartKind.FILE_POS) {
            throw DataXException.asDataXException(POSITION_ERROR, String.format(
                    "起点 %s:%d 不在事务边界（首个行事件之前没有 GTID/BEGIN）. 请使用事务边界位点.",
                    spec.getStartBinlogFile(), spec.getStartBinlogPosition()));
        }
        if (skipTxn || !filter.matchTable(tm.getDatabase(), tm.getTable())) {
            return; // 位点照常推进
        }
        if (currentTxn == null) {
            // GTID 模式下 GTID 事件即事务头，正常不会到这里；防御性建事务
            beginTxn(currentGtid, headerTsMillis(header));
        }

        SchemaTracker.TableSchema schema = tracker.get(tm.getDatabase(), tm.getTable());
        int columnCount = tm.getColumnTypes().length;
        long endPos = header == null ? currentPosition : header.getNextPosition();
        for (Object row : rows) {
            if (EventType.isUpdate(type)) {
                @SuppressWarnings("unchecked")
                Map.Entry<Serializable[], Serializable[]> pair = (Map.Entry<Serializable[], Serializable[]>) row;
                if (config.isEmitUpdateBefore()) {
                    currentTxn.addRow(new TxnBuffer.LogicalRow(tm.getDatabase(), tm.getTable(),
                            Constant.OP_UPDATE_BEFORE, TxnBuffer.expand(pair.getKey(), includedBefore, columnCount),
                            tableId, endPos));
                }
                currentTxn.addRow(new TxnBuffer.LogicalRow(tm.getDatabase(), tm.getTable(),
                        Constant.OP_UPDATE_AFTER, TxnBuffer.expand(pair.getValue(), included, columnCount),
                        tableId, endPos));
            } else if (EventType.isWrite(type)) {
                currentTxn.addRow(new TxnBuffer.LogicalRow(tm.getDatabase(), tm.getTable(),
                        Constant.OP_INSERT, TxnBuffer.expand((Serializable[]) row, included, columnCount),
                        tableId, endPos));
            } else if (config.isEmitDelete()) {
                currentTxn.addRow(new TxnBuffer.LogicalRow(tm.getDatabase(), tm.getTable(),
                        Constant.OP_DELETE, TxnBuffer.expand((Serializable[]) row, included, columnCount),
                        tableId, endPos));
            }
        }
    }

    private void commitTxn(long tsMillis, EventHeaderV4 header) {
        if (currentTxn == null) {
            LOG.warn("commit 时无事务上下文（file={}, pos={}），忽略.", currentFile, currentPosition);
            return; // 空事务/未跟踪
        }
        // end 时间戳：第一个提交时间 >= end 的事务即停，该事务不输出
        long commitTs = Math.max(tsMillis, currentTxnTs);
        if (spec.getEndTimestampMillis() != null && commitTs >= spec.getEndTimestampMillis()) {
            LOG.info("事务提交时间 {} >= endTimestampMillis {}，正常结束（该事务不输出）.",
                    commitTs, spec.getEndTimestampMillis());
            finishEnd();
            return;
        }
        long endPos = header == null ? currentPosition : header.getNextPosition();
        currentTxn.setEnd(currentFile, endPos);
        TxnBuffer committed = currentTxn;
        currentTxn = null;

        // GTID 累积（end gtid 判定）
        if (!currentGtid.isEmpty()) {
            GtidSet set = executedGtidSet.isEmpty() ? new GtidSet("") : new GtidSet(executedGtidSet);
            set.add(currentGtid);
            executedGtidSet = set.toString();
        }

        putBlocking(committed);
        committedPosition = new BinlogPosition(currentFile, endPos, executedGtidSet, commitTs);
        currentGtid = "";
        LOG.info("事务提交：gtid={}, rows={}, ts={}, 位点={}:{}",
                committed.getGtid(), committed.getRows().size(), commitTs, currentFile, endPos);

        // end file+pos / gtid 判定
        if (reachedEnd(endPos)) {
            finishEnd();
            return;
        }
        // stopWhenCatchUp 的收口不在提交路径做：否则批写入间隙会被误判追平。
        // 统一由 Task 周期调用 checkCatchUpIdle：过 M 且静默超时才结束。
    }

    private boolean reachedEnd(long endPos) {
        if (spec.getEndBinlogFile() != null
                && currentFile.equals(spec.getEndBinlogFile())
                && endPos >= spec.getEndBinlogPosition()) {
            return true;
        }
        if (endGtid != null && !executedGtidSet.isEmpty()
                && endGtid.isContainedWithin(new GtidSet(executedGtidSet))) {
            return true;
        }
        return false;
    }

    static int compareBinlogFile(String a, String b) {
        int ia = a.lastIndexOf('.');
        int ib = b.lastIndexOf('.');
        String baseA = ia > 0 ? a.substring(0, ia) : a;
        String baseB = ib > 0 ? b.substring(0, ib) : b;
        int base = baseA.compareTo(baseB);
        if (base != 0) {
            return base;
        }
        try {
            long na = ia > 0 ? Long.parseLong(a.substring(ia + 1)) : 0;
            long nb = ib > 0 ? Long.parseLong(b.substring(ib + 1)) : 0;
            return Long.compare(na, nb);
        } catch (NumberFormatException e) {
            return a.compareTo(b);
        }
    }

    private void advancePosition(Event event) {
        if (event.getHeader() instanceof EventHeaderV4) {
            EventHeaderV4 h = event.getHeader();
            if (h.getNextPosition() > 0) {
                currentPosition = h.getNextPosition();
            }
        }
    }

    private static long headerTsMillis(EventHeaderV4 header) {
        // EventHeaderV4.getTimestamp() 库已返回毫秒（反编译/实测核实），不再 ×1000
        return header == null ? 0L : header.getTimestamp();
    }

    private void finishEnd() {
        stopped = true;
        currentTxn = null;
        if (!endDelivered) {
            endDelivered = true;
            offerControl(new Control(Control.Kind.END, null));
        }
    }

    private void fail(DataXException e) {
        stopped = true;
        currentTxn = null;
        offerControl(new Control(Control.Kind.ERROR, e));
    }

    /** ERROR/END 必须送达：队列满时丢弃队尾数据腾位（错误路径数据已无意义）。 */
    private void offerControl(Control control) {
        while (!queue.offer(control)) {
            queue.poll();
        }
    }

    private void putBlocking(TxnBuffer txn) {
        try {
            queue.put(txn);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(DataXException.asDataXException(EVENT_DESERIALIZE_ERROR, "事务入队被中断.", e));
        }
    }

    /** 读线程静默检测（Task 定时调用）：stopWhenCatchUp 且已过 M 且静默超时 → END。 */
    public void checkCatchUpIdle() {
        if (!config.isStopWhenCatchUp() || stopped || catchUpMark == null) {
            return;
        }
        // 尚未消费过任何事务：以启动时初始位点计（零行窗口也要能收口）。
        // 注：服务端 ROTATE（文件切换）也算真实事件，会刷新静默计时——批写入间隙不被误判。
        String file = currentFile;
        long pos = currentPosition;
        BinlogPosition p = committedPosition;
        if (p != null) {
            file = p.getBinlogFile();
            pos = p.getBinlogPosition();
        }
        boolean passed = file.equals(catchUpMark.getBinlogFile())
                ? pos >= catchUpMark.getBinlogPosition()
                : compareBinlogFile(file, catchUpMark.getBinlogFile()) > 0;
        if (passed && System.currentTimeMillis() - lastRealEventMillis > config.getConnectTimeoutSeconds() * 1000L) {
            LOG.info("追平后连续 {} 秒无新事件，stopWhenCatchUp=true，正常结束.", config.getConnectTimeoutSeconds());
            finishEnd();
        }
    }

    /** 供 Task 侧 TABLE_MAP metadata 提取 ENUM/SET 字符串表。 */
    public TableMapEventData tableMap(long tableId) {
        return tableMaps.get(tableId);
    }

    /** ENUM/SET 字符串表（TABLE_MAP 可选元数据；缺失返回 null → converter 报错）。 */
    public static String[] enumSetValues(TableMapEventData tm, int columnIndex, boolean isSet) {
        TableMapEventMetadata md = tm.getEventMetadata();
        if (md == null) {
            return null;
        }
        List<String[]> tables = isSet ? md.getSetStrValues() : md.getEnumStrValues();
        if (tables == null) {
            return null;
        }
        // tables 按「ENUM/SET 列出现顺序」排列，需要把 columnIndex 映射到第几个 ENUM/SET 列
        byte[] types = tm.getColumnTypes();
        int target = isSet
                ? com.github.shyiko.mysql.binlog.event.deserialization.ColumnType.SET.getCode()
                : com.github.shyiko.mysql.binlog.event.deserialization.ColumnType.ENUM.getCode();
        int k = 0;
        for (int i = 0; i < types.length; i++) {
            if ((types[i] & 0xFF) == target) {
                if (i == columnIndex) {
                    return k < tables.size() ? tables.get(k) : null;
                }
                k++;
            }
        }
        return null;
    }

    /** BIT 列长度：TABLE_MAP metadata = (bits/8)<<8 | bytes 之类编码，取低位字节数与高位补位。 */
    public static int bitLength(TableMapEventData tm, int columnIndex) {
        int[] metadata = tm.getColumnMetadata();
        if (metadata == null || columnIndex >= metadata.length) {
            return 1;
        }
        int m = metadata[columnIndex];
        int bytes = m & 0xFF;
        int extraBits = (m >> 8) & 0xFF;
        return bytes * 8 + extraBits;
    }
}