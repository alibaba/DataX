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
 * dx_substr：按列下标截取子串。参数非法、越界、空值都要有确定行为，
 * 因为配置是用户手写的，出错时必须给出可定位的错误码。
 */
public class SubstrTransformerTest {

    private final SubstrTransformer transformer = new SubstrTransformer();

    private DefaultRecord recordWith(String value) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn(value));
        return record;
    }

    @Test
    @DisplayName("转换器名称固定为 dx_substr")
    public void testTransformerName() {
        assertEquals("dx_substr", transformer.getTransformerName());
    }

    @Test
    @DisplayName("按下标与长度截取子串")
    public void testSubstr() {
        Record record = recordWith("dataxTest");
        Record result = transformer.evaluate(record, 0, "0", "5");
        assertEquals("datax", result.getColumn(0).asString());

        Record middle = recordWith("dataxTest");
        transformer.evaluate(middle, 0, "5", "4");
        assertEquals("Test", middle.getColumn(0).asString());
    }

    @Test
    @DisplayName("空字符串与 null 列被跳过，不抛异常")
    public void testNullAndEmptyValue() {
        Record nullRecord = new DefaultRecord();
        nullRecord.addColumn(new StringColumn((String) null));
        assertSame(nullRecord, transformer.evaluate(nullRecord, 0, "0", "1"));
        assertNull(nullRecord.getColumn(0).asString());

        Record emptyRecord = recordWith("");
        assertEquals("", transformer.evaluate(emptyRecord, 0, "0", "3").getColumn(0).asString());
        assertEquals("", transformer.evaluate(emptyRecord, 0, "0", "0").getColumn(0).asString());
    }

    @Test
    @DisplayName("参数个数不为 3 时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testIllegalParameterCount() {
        Record record = recordWith("abc");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "1")).getErrorCode());
    }

    @Test
    @DisplayName("startIndex 越界时报 TRANSFORMER_RUN_EXCEPTION")
    public void testStartIndexOutOfRange() {
        Record record = recordWith("abc");
        assertEquals(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "10", "1")).getErrorCode());
    }

    @Test
    @DisplayName("非数字参数属于配置非法")
    public void testNonNumericParameter() {
        Record record = recordWith("abc");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "a", "1")).getErrorCode());
    }

    @Test
    @DisplayName("列下标越界时抛转换异常，而不是静默丢弃数据")
    public void testColumnIndexOutOfRange() {
        Record record = recordWith("abc");
        assertEquals(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 5, "0", "1")).getErrorCode());
    }
}