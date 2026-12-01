package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * dx_filter：返回 null 表示"过滤掉这条记录"，返回 record 表示保留。
 * 这一语义是 transformer 模块与 writer 之间的契约，必须严格保持一致。
 */
public class FilterTransformerTest {

    private final FilterTransformer transformer = new FilterTransformer();

    private DefaultRecord recordWithString(String value) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn(value));
        return record;
    }

    private DefaultRecord recordWithLong(long value) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new LongColumn(value));
        return record;
    }

    private DefaultRecord recordWithDouble(double value) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new DoubleColumn(value));
        return record;
    }

    @Test
    @DisplayName("转换器名称固定为 dx_filter")
    public void testTransformerName() {
        assertEquals("dx_filter", transformer.getTransformerName());
    }

    @Test
    @DisplayName("like/not like 使用正则全文匹配")
    public void testLikeAndNotLike() {
        assertNull(transformer.evaluate(recordWithString("abc"), 0, "like", "a.*"));
        assertNotNull(transformer.evaluate(recordWithString("abc"), 0, "like", "b.*"));
        assertNotNull(transformer.evaluate(recordWithString("abc"), 0, "not like", "a.*"));
        assertNull(transformer.evaluate(recordWithString("abc"), 0, "not like", "b.*"));
    }

    @Test
    @DisplayName("string 列的比较运算符")
    public void testStringComparison() {
        assertNull(transformer.evaluate(recordWithString("b"), 0, ">", "a"));
        assertNotNull(transformer.evaluate(recordWithString("a"), 0, ">", "a"));
        assertNull(transformer.evaluate(recordWithString("a"), 0, ">=", "a"));
        assertNull(transformer.evaluate(recordWithString("a"), 0, "<", "b"));
        assertNull(transformer.evaluate(recordWithString("a"), 0, "<=", "a"));
        assertNull(transformer.evaluate(recordWithString("a"), 0, "=", "a"));
        assertNotNull(transformer.evaluate(recordWithString("a"), 0, "=", "b"));
        assertNull(transformer.evaluate(recordWithString("a"), 0, "!=", "b"));
        assertNotNull(transformer.evaluate(recordWithString("a"), 0, "!=", "a"));
    }

    @Test
    @DisplayName("数值列按数值比较，而不是字符串比较")
    public void testNumericComparison() {
        // 字符串比较时 "9" > "10"，数值比较则相反
        assertNotNull(transformer.evaluate(recordWithLong(9L), 0, ">", "10"));
        assertNull(transformer.evaluate(recordWithLong(11L), 0, ">", "10"));
        assertNull(transformer.evaluate(recordWithDouble(1.5d), 0, ">=", "1.5"));
        assertNotNull(transformer.evaluate(recordWithDouble(1.4d), 0, ">=", "1.5"));
        assertNull(transformer.evaluate(recordWithLong(10L), 0, "=", "10"));
    }

    @Test
    @DisplayName("空列在 >/< 比较中不参与过滤，在 =/!= null 时可被过滤")
    public void testNullValueSemantics() {
        DefaultRecord nullRecord = new DefaultRecord();
        nullRecord.addColumn(new StringColumn((String) null));

        assertNotNull(transformer.evaluate(nullRecord, 0, ">", "a"));
        assertNotNull(transformer.evaluate(nullRecord, 0, "<", "a"));
        assertNull(transformer.evaluate(nullRecord, 0, "=", "null"));
        assertNotNull(transformer.evaluate(nullRecord, 0, "=", "a"));
        assertNotNull(transformer.evaluate(nullRecord, 0, "!=", "null"));
        assertNull(transformer.evaluate(nullRecord, 0, "!=", "a"));
    }

    @Test
    @DisplayName("布尔列按字符串比较")
    public void testBoolColumnComparison() {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new BoolColumn(Boolean.TRUE));
        assertNull(transformer.evaluate(record, 0, "=", "true"));
        assertNotNull(transformer.evaluate(record, 0, "=", "false"));
    }

    @Test
    @DisplayName("不支持的比较符号报 TRANSFORMER_RUN_EXCEPTION")
    public void testUnsupportedOperator() {
        assertEquals(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(recordWithString("a"), 0, "<>", "b")).getErrorCode());
    }

    @Test
    @DisplayName("比较值为空或参数个数非法报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testIllegalParameters() {
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(recordWithString("a"), 0, "=", "")).getErrorCode());
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(recordWithString("a"), 0, "=")).getErrorCode());
    }

    @Test
    @DisplayName("过滤结果不应修改原始 Record 内容")
    public void testFilterDoesNotModifyRecord() {
        Record record = recordWithString("abc");
        Record filtered = transformer.evaluate(record, 0, "like", "a.*");
        assertNull(filtered);
        assertEquals("abc", record.getColumn(0).asString());
    }
}