package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * dx_lower_case：把字符串列转换为小写，非字符串列跳过。
 */
public class LowerCaseTransformerTest {

    private final LowerCaseTransformer transformer = new LowerCaseTransformer();

    private DefaultRecord recordWith(String value) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn(value));
        return record;
    }

    @Test
    @DisplayName("转换器名称固定为 dx_lower_case")
    public void testTransformerName() {
        assertEquals("dx_lower_case", transformer.getTransformerName());
    }

    @Test
    @DisplayName("字符串转换为小写")
    public void testLowerCase() {
        Record record = recordWith("DataX");
        assertSame(record, transformer.evaluate(record, 0));
        assertEquals("datax", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("只转换指定下标的列")
    public void testOnlyTargetColumn() {
        Record record = new DefaultRecord();
        record.addColumn(new StringColumn("FIRST"));
        record.addColumn(new StringColumn("DataX"));
        transformer.evaluate(record, 1);
        assertEquals("FIRST", record.getColumn(0).asString());
        assertEquals("datax", record.getColumn(1).asString());
    }

    @Test
    @DisplayName("相同值不修改列")
    public void testSameValue() {
        Record record = recordWith("datax");
        StringColumn column = (StringColumn) record.getColumn(0);
        transformer.evaluate(record, 0);
        assertSame(column, record.getColumn(0));
    }

    @Test
    @DisplayName("null 列被跳过")
    public void testNullValue() {
        Record record = new DefaultRecord();
        record.addColumn(new StringColumn((String) null));
        assertSame(record, transformer.evaluate(record, 0));
        assertNull(record.getColumn(0).asString());
    }

    @Test
    @DisplayName("非字符串列被跳过")
    public void testNonStringColumn() {
        Record record = new DefaultRecord();
        record.addColumn(new LongColumn(123L));
        assertSame(record, transformer.evaluate(record, 0));
        assertEquals(123L, record.getColumn(0).asLong().longValue());
    }

    @Test
    @DisplayName("参数个数不为 1 时报 IllegalArgumentException")
    public void testIllegalParameterCount() {
        Record record = recordWith("DataX");
        assertThrows(IllegalArgumentException.class,
                () -> transformer.evaluate(record, 0, "extra"));
    }
}
