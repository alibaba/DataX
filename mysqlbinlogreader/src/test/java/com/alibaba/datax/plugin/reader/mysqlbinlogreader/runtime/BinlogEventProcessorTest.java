package com.alibaba.datax.plugin.reader.mysqlbinlogreader.runtime;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.BinlogReaderConfig;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.Constant;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.runtime.BinlogEventProcessor;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.runtime.TxnBuffer;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.ColumnMeta;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.SchemaTracker;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.TableFilter;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.util.BinlogPosition;
import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;
import java.io.Serializable;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 事件状态机：窗口边界/事务原子/UPDATE 拆行/开关/SKIP 位点推进/多 end 先到先停。 */
public class BinlogEventProcessorTest {

    private BlockingQueue<TxnBuffer> queue;
    private SchemaTracker tracker;
    private TableFilter filter;

    @BeforeEach
    public void setUp() {
        queue = new ArrayBlockingQueue<TxnBuffer>(64);
        tracker = new SchemaTracker((db, table) -> Arrays.asList(
                new ColumnMeta("id", "int", "int(11)", null, true),
                new ColumnMeta("name", "varchar", "varchar(64)", "utf8mb4", false)));
        tracker.preload("shop", "t1");
    }

    private BinlogReaderConfig config(Map<String, Object> connExtra, Map<String, Object> rootExtra) {
        Map<String, Object> c = new LinkedHashMap<String, Object>();
        c.put("jdbcUrl", Arrays.asList("jdbc:mysql://127.0.0.1:3306"));
        c.put("username", "u");
        c.put("password", "p");
        c.put("database", Arrays.asList("shop"));
        c.put("table", Arrays.asList("t1"));
        if (connExtra != null) {
            c.putAll(connExtra);
        }
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("column", Arrays.asList("id"));
        root.put("connection", Arrays.asList(c));
        if (rootExtra != null) {
            root.putAll(rootExtra);
        }
        return BinlogReaderConfig.parse(Configuration.from(root));
    }

    private BinlogEventProcessor processor(BinlogReaderConfig config, BinlogPosition mark) {
        BinlogReaderConfig.ConnSpec spec = config.getConnections().get(0);
        filter = new TableFilter(spec.getDatabasePatterns(), spec.getTablePatterns());
        return new BinlogEventProcessor(spec, config, filter, tracker, queue, mark,
                "mysql-bin.000001", 4L, true);
    }

    private static Event event(EventType type, com.github.shyiko.mysql.binlog.event.EventData data,
                               long tsMillis, long nextPos) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        header.setTimestamp(tsMillis); // 库语义：毫秒（deserializer 已 ×1000）
        header.setNextPosition(nextPos);
        header.setServerId(1);
        return new Event(header, data);
    }

    private static GtidEventData gtid(String gtid) {
        GtidEventData data = new GtidEventData();
        data.setGtid(gtid);
        return data;
    }

    private static QueryEventData query(String sql) {
        QueryEventData data = new QueryEventData();
        data.setSql(sql);
        data.setDatabase("shop");
        return data;
    }

    private static TableMapEventData tableMap(long tableId, String db, String table) {
        TableMapEventData tm = new TableMapEventData();
        tm.setTableId(tableId);
        tm.setDatabase(db);
        tm.setTable(table);
        tm.setColumnTypes(new byte[]{3, 15}); // LONG, VARCHAR
        tm.setColumnMetadata(new int[]{0, 64});
        return tm;
    }

    private static WriteRowsEventData write(long tableId, Serializable[]... rows) {
        WriteRowsEventData data = new WriteRowsEventData();
        data.setTableId(tableId);
        BitSet all = new BitSet();
        all.set(0, 2);
        data.setIncludedColumns(all);
        List<Serializable[]> rowList = new ArrayList<Serializable[]>();
        for (Serializable[] r : rows) {
            rowList.add(r);
        }
        data.setRows(rowList);
        return data;
    }

    private static UpdateRowsEventData update(long tableId, Serializable[] before, Serializable[] after) {
        UpdateRowsEventData data = new UpdateRowsEventData();
        data.setTableId(tableId);
        BitSet all = new BitSet();
        all.set(0, 2);
        data.setIncludedColumnsBeforeUpdate(all);
        data.setIncludedColumns(all);
        List<Map.Entry<Serializable[], Serializable[]>> rows = new ArrayList<Map.Entry<Serializable[], Serializable[]>>();
        rows.add(new AbstractMap.SimpleImmutableEntry<Serializable[], Serializable[]>(before, after));
        data.setRows(rows);
        return data;
    }

    private static DeleteRowsEventData delete(long tableId, Serializable[] row) {
        DeleteRowsEventData data = new DeleteRowsEventData();
        data.setTableId(tableId);
        BitSet all = new BitSet();
        all.set(0, 2);
        data.setIncludedColumns(all);
        List<Serializable[]> delRows = new ArrayList<Serializable[]>();
        delRows.add(row);
        data.setRows(delRows);
        return data;
    }

    private static XidEventData xid() {
        return new XidEventData();
    }

    /** 一个完整事务：GTID → TABLE_MAP → 行 → XID。 */
    private void feedInsertTxn(BinlogEventProcessor p, String gtid, long ts, long basePos, Serializable[] row) {
        p.onEvent(event(EventType.GTID, gtid(gtid), ts, basePos));
        p.onEvent(event(EventType.TABLE_MAP, tableMap(10, "shop", "t1"), ts, basePos + 50));
        p.onEvent(event(EventType.EXT_WRITE_ROWS, write(10, row), ts, basePos + 100));
        p.onEvent(event(EventType.XID, xid(), ts, basePos + 120));
    }

    // ── 基础流 ────────────────────────────────────────────────

    @Test
    public void queuedRowKeepsSchemaAndTableMapAcrossDdl() {
        BinlogEventProcessor p = processor(config(null, null), null);
        feedInsertTxn(p, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1", 1000_000L, 100, new Serializable[]{1, "a"});
        p.onEvent(event(EventType.QUERY, query("ALTER TABLE t1 DROP COLUMN name"), 1001_000L, 300));
        p.onEvent(event(EventType.TABLE_MAP, tableMap(10, "shop", "other"), 1002_000L, 350));

        assertEquals(-1, tracker.get("shop", "t1").indexOf("name"));
        TxnBuffer.LogicalRow row = queue.remove().getRows().get(0);
        assertEquals("t1", row.getTableMap().getTable());
        assertEquals(1, row.getSchema().indexOf("name"));
        assertEquals("a", row.getValues()[row.getSchema().indexOf("name")]);
    }

    @Test
    public void insertCommitProducesOneTxn() {
        BinlogEventProcessor p = processor(config(null, null), null);
        feedInsertTxn(p, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1", 1000_000L, 100, new Serializable[]{1, "a"});
        TxnBuffer txn = queue.poll();
        assertNotNull(txn);
        assertEquals(1, txn.getRows().size());
        assertEquals(Constant.OP_INSERT, txn.getRows().get(0).getOp());
        assertEquals("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1", txn.getGtid());
        assertEquals(1000_000L, txn.getTimestampMillis());
        assertEquals(220L, txn.getEndBinlogPosition());
        assertEquals(220L, p.getCommittedPosition().getBinlogPosition());
    }

    @Test
    public void updateSplitsBeforeAfter() {
        BinlogEventProcessor p = processor(config(null, null), null);
        p.onEvent(event(EventType.GTID, gtid("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1"), 1000_000L, 100));
        p.onEvent(event(EventType.TABLE_MAP, tableMap(10, "shop", "t1"), 1000_000L, 150));
        p.onEvent(event(EventType.EXT_UPDATE_ROWS,
                update(10, new Serializable[]{1, "old"}, new Serializable[]{1, "new"}), 1000_000L, 200));
        p.onEvent(event(EventType.XID, xid(), 1000_000L, 220));
        TxnBuffer txn = queue.poll();
        assertEquals(2, txn.getRows().size());
        assertEquals(Constant.OP_UPDATE_BEFORE, txn.getRows().get(0).getOp());
        assertEquals(Constant.OP_UPDATE_AFTER, txn.getRows().get(1).getOp());
        // 双行共享同一 event 结束位点
        assertEquals(txn.getRows().get(0).getEventEndPosition(), txn.getRows().get(1).getEventEndPosition());
    }

    @Test
    public void emitUpdateBeforeFalseOnlyAfter() {
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("emitUpdateBefore", false);
        BinlogEventProcessor p = processor(config(null, root), null);
        p.onEvent(event(EventType.GTID, gtid("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1"), 1000_000L, 100));
        p.onEvent(event(EventType.TABLE_MAP, tableMap(10, "shop", "t1"), 1000_000L, 150));
        p.onEvent(event(EventType.EXT_UPDATE_ROWS,
                update(10, new Serializable[]{1, "old"}, new Serializable[]{1, "new"}), 1000_000L, 200));
        p.onEvent(event(EventType.XID, xid(), 1000_000L, 220));
        TxnBuffer txn = queue.poll();
        assertEquals(1, txn.getRows().size());
        assertEquals(Constant.OP_UPDATE_AFTER, txn.getRows().get(0).getOp());
    }

    @Test
    public void emitDeleteFalseSkipsDelete() {
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("emitDelete", false);
        BinlogEventProcessor p = processor(config(null, root), null);
        p.onEvent(event(EventType.GTID, gtid("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1"), 1000_000L, 100));
        p.onEvent(event(EventType.TABLE_MAP, tableMap(10, "shop", "t1"), 1000_000L, 150));
        p.onEvent(event(EventType.EXT_DELETE_ROWS, delete(10, new Serializable[]{1, "a"}), 1000_000L, 200));
        p.onEvent(event(EventType.XID, xid(), 1000_000L, 220));
        TxnBuffer txn = queue.poll();
        assertEquals(0, txn.getRows().size()); // 事务仍提交（位点推进），只是无行
        assertEquals(220L, p.getCommittedPosition().getBinlogPosition());
    }

    // ── 窗口 ──────────────────────────────────────────────────

    @Test
    public void timestampStartSkipsEarlierTxn() {
        Map<String, Object> conn = new LinkedHashMap<String, Object>();
        conn.put("startTimestampMillis", 2000_000L);
        BinlogEventProcessor p = processor(config(conn, null), null);
        feedInsertTxn(p, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1", 1000_000L, 100, new Serializable[]{1, "a"}); // skip
        feedInsertTxn(p, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:2", 2000_000L, 300, new Serializable[]{2, "b"}); // 边界含
        // 被跳过的事务仍提交（空行，位点推进），数据事务紧随其后
        TxnBuffer skipped = queue.poll();
        assertNotNull(skipped);
        assertEquals(0, skipped.getRows().size());
        TxnBuffer txn = queue.poll();
        assertNotNull(txn);
        assertEquals("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:2", txn.getGtid());
        assertEquals(1, txn.getRows().size());
        assertNull(queue.poll());
    }

    @Test
    public void timestampEndExcludesBoundaryTxnAndStops() {
        Map<String, Object> conn = new LinkedHashMap<String, Object>();
        conn.put("endTimestampMillis", 2000_000L);
        BinlogEventProcessor p = processor(config(conn, null), null);
        feedInsertTxn(p, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1", 1999_000L, 100, new Serializable[]{1, "a"});
        feedInsertTxn(p, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:2", 2000_000L, 300, new Serializable[]{2, "b"}); // >= end：不输出且停
        TxnBuffer txn = queue.poll();
        assertEquals("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1", txn.getGtid());
        TxnBuffer control = queue.poll();
        assertTrue(control instanceof BinlogEventProcessor.Control);
        assertEquals(BinlogEventProcessor.Control.Kind.END, ((BinlogEventProcessor.Control) control).kind);
        assertTrue(p.isStopped());
    }

    @Test
    public void filePosEndStops() {
        Map<String, Object> conn = new LinkedHashMap<String, Object>();
        conn.put("endBinlogFile", "mysql-bin.000001");
        conn.put("endBinlogPosition", 220);
        BinlogEventProcessor p = processor(config(conn, null), null);
        feedInsertTxn(p, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1", 1000_000L, 100, new Serializable[]{1, "a"}); // end pos 220 → 停
        TxnBuffer txn = queue.poll();
        assertEquals(1, txn.getRows().size());
        assertTrue(queue.poll() instanceof BinlogEventProcessor.Control);
    }

    @Test
    public void gtidEndStopsWhenContained() {
        Map<String, Object> conn = new LinkedHashMap<String, Object>();
        conn.put("endGtidSet", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1-2");
        BinlogEventProcessor p = processor(config(conn, null), null);
        feedInsertTxn(p, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1", 1000_000L, 100, new Serializable[]{1, "a"});
        TxnBuffer first = queue.poll();
        assertNotNull(first);
        assertFalse(first instanceof BinlogEventProcessor.Control, "第一个事务后不应停止");
        feedInsertTxn(p, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:2", 1000_000L, 300, new Serializable[]{2, "b"});
        // 剩下一数据事务 + END（第一个已 poll）
        int dataTxns = 0;
        boolean end = false;
        TxnBuffer t;
        while ((t = queue.poll()) != null) {
            if (t instanceof BinlogEventProcessor.Control) {
                end = true;
            } else {
                dataTxns++;
            }
        }
        assertEquals(1, dataTxns);
        assertTrue(end);
    }

    @Test
    public void filePosStartMidTxnFails() {
        Map<String, Object> conn = new LinkedHashMap<String, Object>();
        conn.put("startBinlogFile", "mysql-bin.000001");
        conn.put("startBinlogPosition", 150);
        BinlogEventProcessor p = processor(config(conn, null), null);
        // 无 GTID/BEGIN 直接行事件
        p.onEvent(event(EventType.TABLE_MAP, tableMap(10, "shop", "t1"), 1000_000L, 150));
        p.onEvent(event(EventType.EXT_WRITE_ROWS, write(10, new Serializable[]{1, "a"}), 1000_000L, 200));
        TxnBuffer control = queue.poll();
        assertTrue(control instanceof BinlogEventProcessor.Control);
        assertEquals(BinlogEventProcessor.Control.Kind.ERROR, ((BinlogEventProcessor.Control) control).kind);
        assertTrue(((BinlogEventProcessor.Control) control).cause.getMessage().contains("事务边界"));
    }

    @Test
    public void stopWhenCatchUpAfterIdle() throws Exception {
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("stopWhenCatchUp", true);
        root.put("connectTimeoutSeconds", 1);
        BinlogPosition mark = new BinlogPosition("mysql-bin.000001", 200, "", 0);
        BinlogEventProcessor p = processor(config(null, root), mark);
        feedInsertTxn(p, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1", 1000_000L, 100, new Serializable[]{1, "a"}); // end 220 >= 200
        assertNotNull(queue.poll());
        // 提交路径不收口（避免批写入间隙误判）；静默窗口超时后才 END
        assertNull(queue.poll());
        Thread.sleep(1200);
        p.checkCatchUpIdle();
        assertTrue(queue.poll() instanceof BinlogEventProcessor.Control);
    }

    // ── 过滤与位点 ─────────────────────────────────────────────

    @Test
    public void unmatchedTableSkippedButPositionAdvances() {
        BinlogEventProcessor p = processor(config(null, null), null);
        p.onEvent(event(EventType.GTID, gtid("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1"), 1000_000L, 100));
        p.onEvent(event(EventType.TABLE_MAP, tableMap(11, "shop", "other"), 1000_000L, 150));
        p.onEvent(event(EventType.EXT_WRITE_ROWS, write(11, new Serializable[]{9, "x"}), 1000_000L, 200));
        p.onEvent(event(EventType.XID, xid(), 1000_000L, 220));
        TxnBuffer txn = queue.poll();
        assertEquals(0, txn.getRows().size());
        assertEquals(220L, p.getCommittedPosition().getBinlogPosition());
    }

    @Test
    public void rotateSwitchesFile() {
        BinlogEventProcessor p = processor(config(null, null), null);
        RotateEventData rotate = new RotateEventData();
        rotate.setBinlogFilename("mysql-bin.000002");
        rotate.setBinlogPosition(4);
        p.onEvent(event(EventType.ROTATE, rotate, 1000_000L, 0));
        feedInsertTxn(p, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:1", 1000_000L, 100, new Serializable[]{1, "a"});
        TxnBuffer txn = queue.poll();
        assertEquals("mysql-bin.000002", txn.getEndBinlogFile());
    }

    @Test
    public void compareBinlogFileNumeric() {
        assertTrue(BinlogEventProcessor.compareBinlogFile("mysql-bin.000010", "mysql-bin.000002") > 0);
        assertTrue(BinlogEventProcessor.compareBinlogFile("mysql-bin.000002", "mysql-bin.000010") < 0);
        assertEquals(0, BinlogEventProcessor.compareBinlogFile("mysql-bin.000002", "mysql-bin.000002"));
    }

    @Test
    public void mariadbGtidEventFails() {
        BinlogEventProcessor p = processor(config(null, null), null);
        p.onEvent(event(EventType.MARIADB_GTID, new com.github.shyiko.mysql.binlog.event.MariadbGtidEventData(), 1000_000L, 100));
        TxnBuffer control = queue.poll();
        assertTrue(control instanceof BinlogEventProcessor.Control);
        assertEquals(BinlogEventProcessor.Control.Kind.ERROR, ((BinlogEventProcessor.Control) control).kind);
    }
}