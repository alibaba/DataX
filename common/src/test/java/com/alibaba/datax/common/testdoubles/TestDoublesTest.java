package com.alibaba.datax.common.testdoubles;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 公共测试替身自身的单元测试。 */
@DisplayName("testdoubles 公共设施")
class TestDoublesTest {

    @Test
    @DisplayName("row() 按运行时类型选择 Column 实现")
    void rowMapsTypes() {
        Record record = TestRecords.row(1L, "Alice", 95.5d, true,
                java.sql.Date.valueOf("2024-01-15"), null, "bin".getBytes(), new BigDecimal("1.25"));
        assertEquals(8, record.getColumnNumber());
        assertEquals(Long.valueOf(1L), record.getColumn(0).asLong());
        assertEquals("Alice", record.getColumn(1).asString());
        assertEquals(95.5d, record.getColumn(2).asDouble(), 0.0001d);
        assertTrue(record.getColumn(3).asBoolean());
        assertEquals("2024-01-15", record.getColumn(4).asString().substring(0, 10));
        assertNull(record.getColumn(5).asString());
        assertEquals("bin", new String(record.getColumn(6).asBytes()));
        assertEquals(new BigDecimal("1.25"), record.getColumn(7).asBigDecimal());
    }

    @Test
    @DisplayName("typedRow() 覆盖五种内部类型")
    void typedRow() {
        Record record = TestRecords.typedRow(7L, "bob", 88.25d, false, "2024-04-01");
        assertEquals(Arrays.asList("7", "bob", "88.25", "false"),
                TestRecords.asStrings(record).subList(0, 4));
    }

    @Test
    @DisplayName("ListRecord.setColumn 自动补位、越界 getColumn 返回 null")
    void listRecordSemantics() {
        TestRecords.ListRecord record = new TestRecords.ListRecord();
        record.setColumn(2, new com.alibaba.datax.common.element.LongColumn(3L));
        assertEquals(3, record.getColumnNumber());
        assertNull(record.getColumn(0));
        assertNull(record.getColumn(-1));
        assertNull(record.getColumn(3));
        assertEquals(Long.valueOf(3L), record.getColumn(2).asLong());
    }

    @Test
    @DisplayName("receiver 顺序供给、耗尽返回 null")
    void receiverDrains() {
        Record first = TestRecords.row(1L);
        Record second = TestRecords.row(2L);
        TestRecords.ListRecordReceiver receiver = TestRecords.receiver(first, second);
        assertEquals(first, receiver.getFromReader());
        assertEquals(second, receiver.getFromReader());
        assertNull(receiver.getFromReader());
        receiver.shutdown();
    }

    @Test
    @DisplayName("CollectingRecordSender 收集 Record 并可转字符串行")
    void senderCollects() {
        CollectingRecordSender sender = new CollectingRecordSender();
        Record record = sender.createRecord();
        record.addColumn(new com.alibaba.datax.common.element.StringColumn("a"));
        record.addColumn(new com.alibaba.datax.common.element.LongColumn(2L));
        sender.sendToWriter(record);
        sender.flush();
        sender.terminate();
        sender.shutdown();
        assertEquals(1, sender.getRecords().size());
        assertEquals(Arrays.asList(Arrays.asList("a", "2")), sender.getRows());
    }

    @Test
    @DisplayName("noDirty 收到脏数据立即 AssertionError")
    void noDirtyFails() {
        TaskPluginCollector collector = TestCollectors.noDirty();
        Record dirty = TestRecords.row("bad");
        AssertionError error = assertThrows(AssertionError.class,
                () -> collector.collectDirtyRecord(dirty, new IllegalStateException("boom"), "写失败"));
        assertTrue(error.getMessage().contains("写失败"));
        // 无异常的 collectMessage 不影响
        collector.collectMessage("k", "v");
    }

    @Test
    @DisplayName("counting 计数并保留最后错误信息（异常 message 优先）")
    void countingCounts() {
        TestCollectors.Counting collector = TestCollectors.counting();
        collector.collectDirtyRecord(TestRecords.row(1L), new IllegalStateException("t-msg"), "e-msg");
        collector.collectDirtyRecord(TestRecords.row(2L), null, "only-e");
        assertEquals(2, collector.getDirtyCount());
        assertEquals("only-e", collector.getLastErrorMessage());
    }

    @Test
    @DisplayName("recording 全量留痕")
    void recordingKeepsAll() {
        TestCollectors.Recording collector = TestCollectors.recording();
        Record dirty = TestRecords.row(1L);
        collector.collectDirtyRecord(dirty, null, "m1");
        collector.collectDirtyRecord(TestRecords.row(2L), null, "m2");
        assertEquals(Arrays.asList("m1", "m2"), collector.getDirtyMessages());
        assertEquals(dirty, collector.getDirtyRecords().get(0).record);
    }

    @Test
    @DisplayName("不支持的造数类型给出明确报错")
    void unsupportedType() {
        assertThrows(IllegalArgumentException.class, () -> TestRecords.row(new Object()));
    }

    @Test
    @DisplayName("asStrings 对 null 列保持 null")
    void asStringsNullColumn() {
        TestRecords.ListRecord record = new TestRecords.ListRecord();
        record.setColumn(1, new com.alibaba.datax.common.element.StringColumn("x"));
        List<String> row = TestRecords.asStrings(record);
        assertEquals(Arrays.asList(null, "x"), row);
    }
}