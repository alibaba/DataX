package com.alibaba.datax.plugin.reader.mysqlbinlogreader.runtime;

import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.SchemaTracker;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Map;

/**
 * 一个已提交事务的逻辑行缓冲（读线程构建，主线程消费后只读）。
 * 逻辑行的 values 是按 includedColumns 还原的全列数组（未包含列为 null），
 * UPDATE 在入缓冲时已拆成 BEFORE/AFTER 两个逻辑行。
 */
public class TxnBuffer {

    /** 单行变更。 */
    public static final class LogicalRow {
        // 消费时读线程可能已处理后续 DDL 或复用了 tableId。
        final TableMapEventData tableMap;
        final SchemaTracker.TableSchema schema;
        final String op;
        final Serializable[] values;
        final long eventEndPosition;

        LogicalRow(TableMapEventData tableMap, SchemaTracker.TableSchema schema, String op,
                   Serializable[] values, long eventEndPosition) {
            this.tableMap = tableMap;
            this.schema = schema;
            this.op = op;
            this.values = values;
            this.eventEndPosition = eventEndPosition;
        }

        public String getDatabase() { return tableMap.getDatabase(); }
        public String getTable() { return tableMap.getTable(); }
        public TableMapEventData getTableMap() { return tableMap; }
        public SchemaTracker.TableSchema getSchema() { return schema; }
        public String getOp() { return op; }
        public Serializable[] getValues() { return values; }
        public long getTableId() { return tableMap.getTableId(); }
        public long getEventEndPosition() { return eventEndPosition; }
    }

    private final List<LogicalRow> rows = new ArrayList<LogicalRow>();
    private String gtid = "";
    private long timestampMillis;
    private String endBinlogFile;
    private long endBinlogPosition;

    void addRow(LogicalRow row) {
        // 不设行数上限：超大事务由 JVM 堆内存自然约束（OOM 即任务失败，不会部分输出）
        rows.add(row);
    }

    public List<LogicalRow> getRows() { return rows; }
    public String getGtid() { return gtid; }
    public long getTimestampMillis() { return timestampMillis; }
    public String getEndBinlogFile() { return endBinlogFile; }
    public long getEndBinlogPosition() { return endBinlogPosition; }

    void setGtid(String gtid) { this.gtid = gtid == null ? "" : gtid; }
    void setTimestampMillis(long timestampMillis) { this.timestampMillis = timestampMillis; }
    void setEnd(String file, long position) {
        this.endBinlogFile = file;
        this.endBinlogPosition = position;
    }

    /** includedColumns BitSet → 全列数组（未包含列 = null）。 */
    static Serializable[] expand(Serializable[] compact, BitSet included, int columnCount) {
        Serializable[] full = new Serializable[columnCount];
        int k = 0;
        for (int i = 0; i < columnCount; i++) {
            if (included.get(i)) {
                full[i] = compact[k++];
            }
        }
        return full;
    }

    /** UPDATE 行的 before/after 成对结构。 */
    static Map.Entry<Serializable[], Serializable[]> pair(Serializable[] before, Serializable[] after) {
        return new java.util.AbstractMap.SimpleImmutableEntry<Serializable[], Serializable[]>(before, after);
    }
}