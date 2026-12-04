package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * dx_replace：把指定区间替换为指定字符串，常用于手机号/身份证脱敏。
 */
public class ReplaceTransformerTest {

    private final ReplaceTransformer transformer = new ReplaceTransformer();

    private DefaultRecord recordWith(String value) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn(value));
        return record;
    }

    @Test
    @DisplayName("转换器名称固定为 dx_replace")
    public void testTransformerName() {
        assertEquals("dx_replace", transformer.getTransformerName());
    }

    @Test
    @DisplayName("替换指定区间")
    public void testReplace() {
        Record record = recordWith("13812345678");
        transformer.evaluate(record, 0, "3", "4", "****");
        assertEquals("138****5678", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("替换串允许为空，等价于删除区间")
    public void testReplaceWithEmptyString() {
        Record record = recordWith("dataxTest");
        transformer.evaluate(record, 0, "5", "4", "");
        assertEquals("datax", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("null 列被跳过")
    public void testNullValue() {
        Record record = new DefaultRecord();
        record.addColumn(new StringColumn((String) null));
        assertSame(record, transformer.evaluate(record, 0, "0", "1", "*"));
        assertNull(record.getColumn(0).asString());
    }

    @Test
    @DisplayName("参数个数不为 4 时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testIllegalParameterCount() {
        Record record = recordWith("abc");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "1", "1")).getErrorCode());
    }

    @Test
    @DisplayName("startIndex 越界时报 TRANSFORMER_RUN_EXCEPTION")
    public void testStartIndexOutOfRange() {
        Record record = recordWith("abc");
        assertEquals(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "5", "1", "*")).getErrorCode());
    }

    @Test
    @DisplayName("列下标越界时报 TRANSFORMER_RUN_EXCEPTION")
    public void testColumnIndexOutOfRange() {
        Record record = recordWith("abc");
        assertEquals(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 9, "0", "1", "*")).getErrorCode());
    }
}