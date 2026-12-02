package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * dx_pad：把列值补齐/截断到固定长度（l=左补，r=右补）。
 */
public class PadTransformerTest {

    private final PadTransformer transformer = new PadTransformer();

    private DefaultRecord recordWith(String value) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn(value));
        return record;
    }

    @Test
    @DisplayName("转换器名称固定为 dx_pad")
    public void testTransformerName() {
        assertEquals("dx_pad", transformer.getTransformerName());
    }

    @Test
    @DisplayName("右补：长度不足时在末尾补 padString")
    public void testPadRight() {
        Record record = recordWith("abc");
        transformer.evaluate(record, 0, "r", "6", "xy");
        assertEquals("abcxyx", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("左补：长度不足时在开头补 padString")
    public void testPadLeft() {
        Record record = recordWith("abc");
        transformer.evaluate(record, 0, "l", "7", "12");
        assertEquals("1212abc", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("长度足够时直接截断")
    public void testTruncate() {
        Record record = recordWith("dataxTest");
        transformer.evaluate(record, 0, "r", "5", "*");
        assertEquals("datax", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("null 值按空字符串补齐")
    public void testPadNullValue() {
        Record record = new DefaultRecord();
        record.addColumn(new StringColumn((String) null));
        transformer.evaluate(record, 0, "r", "3", "0");
        assertEquals("000", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("padType 非法时报 TRANSFORMER_RUN_EXCEPTION")
    public void testIllegalPadType() {
        Record record = recordWith("abc");
        assertEquals(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "x", "6", "*")).getErrorCode());
    }

    @Test
    @DisplayName("参数个数非法时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testIllegalParameterCount() {
        Record record = recordWith("abc");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "r", "6")).getErrorCode());
    }
}