package com.alibaba.datax.core.transport.record;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.core.util.FrameworkErrorCode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * DefaultRecord 是 DataX 数据传输的默认载体，byteSize / memorySize 会被 channel 用于限流与内存控制，
 * 因此新增、覆盖、扩容列时的统计必须准确。
 */
public class DefaultRecordTest {

    @Test
    @DisplayName("新增列会累加数量与字节数")
    public void testAddColumn() {
        DefaultRecord record = new DefaultRecord();
        assertEquals(0, record.getColumnNumber());
        assertEquals(0, record.getByteSize());

        record.addColumn(new StringColumn("abc"));
        record.addColumn(new LongColumn(100L));

        assertEquals(2, record.getColumnNumber());
        assertEquals(3 + 8, record.getByteSize());
        assertTrue(record.getMemorySize() > 0);
        assertEquals("abc", record.getColumn(0).asString());
        assertEquals("100", record.getColumn(1).asString());
    }

    @Test
    @DisplayName("越界或负数下标读取返回 null")
    public void testGetColumnOutOfRange() {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn("a"));
        assertNull(record.getColumn(-1));
        assertNull(record.getColumn(1));
    }

    @Test
    @DisplayName("setColumn 覆盖已存在的列时同步修正字节数")
    public void testSetExistingColumn() {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn("abc"));
        int before = record.getByteSize();

        record.setColumn(0, new StringColumn("abcdef"));
        assertEquals("abcdef", record.getColumn(0).asString());
        assertEquals(before + 3, record.getByteSize());
    }

    @Test
    @DisplayName("setColumn 超过当前列数时自动扩容，中间列保持 null")
    public void testSetColumnExpandsCapacity() {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn("a"));

        record.setColumn(3, new StringColumn("d"));
        assertEquals(4, record.getColumnNumber());
        assertNull(record.getColumn(1));
        assertNull(record.getColumn(2));
        assertEquals("d", record.getColumn(3).asString());
    }

    @Test
    @DisplayName("负数下标 setColumn 抛出 ARGUMENT_ERROR")
    public void testSetColumnWithNegativeIndex() {
        DefaultRecord record = new DefaultRecord();
        DataXException e = assertThrows(DataXException.class,
                () -> record.setColumn(-1, new StringColumn("a")));
        assertEquals(FrameworkErrorCode.ARGUMENT_ERROR, e.getErrorCode());
    }

    @Test
    @DisplayName("meta 用于传递附加信息")
    public void testMeta() {
        DefaultRecord record = new DefaultRecord();
        assertNull(record.getMeta());
        Map<String, String> meta = new HashMap<String, String>();
        meta.put("k", "v");
        record.setMeta(meta);
        assertSame(meta, record.getMeta());
        assertEquals("v", record.getMeta().get("k"));
    }

    @Test
    @DisplayName("toString 输出列数与数据")
    public void testToString() {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn("datax"));
        String text = record.toString();
        assertTrue(text.contains("\"size\":1"));
        assertTrue(text.contains("datax"));
        assertNotNull(record.toString());
    }

    @Test
    @DisplayName("TerminateRecord 是单例哨兵，不携带任何数据")
    public void testTerminateRecord() {
        TerminateRecord terminate = TerminateRecord.get();
        assertSame(terminate, TerminateRecord.get());
        assertEquals(0, terminate.getColumnNumber());
        assertEquals(0, terminate.getByteSize());
        assertEquals(0, terminate.getMemorySize());
        assertNull(terminate.getColumn(0));
        terminate.addColumn(new StringColumn("ignored"));
        assertEquals(0, terminate.getColumnNumber());
        Column column = new StringColumn("ignored");
        terminate.setColumn(0, column);
        assertEquals(0, terminate.getColumnNumber());
    }
}