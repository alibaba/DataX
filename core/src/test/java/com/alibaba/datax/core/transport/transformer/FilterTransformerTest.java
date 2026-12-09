package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.BytesColumn;
import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn;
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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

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

    private DefaultRecord recordWith(Column column) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(column);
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
    @DisplayName("参数个数非法或比较值为 null 报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testIllegalParameters() {
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(recordWithString("a"), 0, "=")).getErrorCode());
        // 真正的 null 参数仍然非法（配置必须显式给出比较值）
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(recordWithString("a"), 0, "=", null)).getErrorCode());
    }

    @Test
    @DisplayName("过滤结果不应修改原始 Record 内容")
    public void testFilterDoesNotModifyRecord() {
        Record record = recordWithString("abc");
        Record filtered = transformer.evaluate(record, 0, "like", "a.*");
        assertNull(filtered);
        assertEquals("abc", record.getColumn(0).asString());
    }

    // ------------------------------------------------------------------
    // #1383：空串 "" 是合法的比较值，可用于过滤空字符串字段
    // ------------------------------------------------------------------

    @Test
    @DisplayName("#1383 空串可作为比较值：= \"\" 过滤空字符串字段")
    public void testEmptyStringEquality() {
        // 空字符串字段 = "" 命中，被过滤
        assertNull(transformer.evaluate(recordWithString(""), 0, "=", ""));
        // 非空字符串字段 = "" 不命中，保留
        assertNotNull(transformer.evaluate(recordWithString("abc"), 0, "=", ""));
        // null 字段 = "" 不命中（null 与空串是不同语义），保留
        assertNotNull(transformer.evaluate(recordWith(new StringColumn((String) null)), 0, "=", ""));
    }

    @Test
    @DisplayName("#1383 空串可作为比较值：!= \"\" 过滤非空字符串字段")
    public void testEmptyStringInequality() {
        assertNull(transformer.evaluate(recordWithString("abc"), 0, "!=", ""));
        assertNotNull(transformer.evaluate(recordWithString(""), 0, "!=", ""));
        // null 字段 != "" 命中（null 不等于空串），被过滤
        assertNull(transformer.evaluate(recordWith(new StringColumn((String) null)), 0, "!=", ""));
    }

    @Test
    @DisplayName("#1383 空串可用于 like/not like 与大小比较")
    public void testEmptyStringLikeAndOrdering() {
        // "" 作为正则只匹配空串
        assertNull(transformer.evaluate(recordWithString(""), 0, "like", ""));
        assertNotNull(transformer.evaluate(recordWithString("abc"), 0, "like", ""));
        assertNull(transformer.evaluate(recordWithString("abc"), 0, "not like", ""));
        // 空串在字典序中最小
        assertNull(transformer.evaluate(recordWithString("abc"), 0, ">", ""));
        assertNotNull(transformer.evaluate(recordWithString(""), 0, ">", ""));
        assertNull(transformer.evaluate(recordWithString(""), 0, "<=", ""));
    }

    @Test
    @DisplayName("#1383 BytesColumn 空值同样支持空串比较")
    public void testEmptyStringBytesColumn() {
        assertNull(transformer.evaluate(recordWith(new BytesColumn(new byte[0])), 0, "=", ""));
        assertNotNull(transformer.evaluate(recordWith(new BytesColumn("abc".getBytes())), 0, "=", ""));
    }

    // ------------------------------------------------------------------
    // #2317：数值列与 "null" 比较按 NULL 语义处理，不再抛 NumberFormatException
    // ------------------------------------------------------------------

    @Test
    @DisplayName("#2317 Long 列 = null：null 行被过滤，非 null 行保留")
    public void testLongNullEquality() {
        // null 行命中 = null，被过滤
        assertNull(transformer.evaluate(recordWith(new LongColumn((Long) null)), 0, "=", "null"));
        // 非 null 行不等于 null，保留（修复前这里会抛 NumberFormatException）
        assertNotNull(transformer.evaluate(recordWithLong(5L), 0, "=", "null"));
        assertNotNull(transformer.evaluate(recordWithLong(0L), 0, "=", "null"));
    }

    @Test
    @DisplayName("#2317 Long 列 != null：非 null 行被过滤，null 行保留")
    public void testLongNullInequality() {
        assertNull(transformer.evaluate(recordWithLong(5L), 0, "!=", "null"));
        assertNotNull(transformer.evaluate(recordWith(new LongColumn((Long) null)), 0, "!=", "null"));
    }

    @Test
    @DisplayName("#2317 Double 列与 null 比较")
    public void testDoubleNullComparison() {
        assertNull(transformer.evaluate(recordWith(new DoubleColumn((Double) null)), 0, "=", "null"));
        assertNotNull(transformer.evaluate(recordWithDouble(1.5d), 0, "=", "null"));
        assertNull(transformer.evaluate(recordWithDouble(1.5d), 0, "!=", "null"));
        assertNotNull(transformer.evaluate(recordWith(new DoubleColumn((Double) null)), 0, "!=", "null"));
    }

    @Test
    @DisplayName("#2317 Date 列与 null 比较")
    public void testDateNullComparison() {
        assertNull(transformer.evaluate(recordWith(new DateColumn((Long) null)), 0, "=", "null"));
        assertNotNull(transformer.evaluate(recordWith(new DateColumn(1000L)), 0, "=", "null"));
        assertNull(transformer.evaluate(recordWith(new DateColumn(1000L)), 0, "!=", "null"));
        assertNotNull(transformer.evaluate(recordWith(new DateColumn((Long) null)), 0, "!=", "null"));
    }

    @Test
    @DisplayName("#2317 数值列与 null 做大小比较：NULL 不参与排序，均保留")
    public void testNumericNullOrdering() {
        for (String op : new String[]{">", "<", ">=", "<="}) {
            // 非 null 数值行与 null 比较，保留
            assertNotNull(transformer.evaluate(recordWithLong(5L), 0, op, "null"));
            assertNotNull(transformer.evaluate(recordWithDouble(1.5d), 0, op, "null"));
            assertNotNull(transformer.evaluate(recordWith(new DateColumn(1000L)), 0, op, "null"));
            // null 行与 null 比较，同样保留
            assertNotNull(transformer.evaluate(recordWith(new LongColumn((Long) null)), 0, op, "null"));
        }
    }

    @Test
    @DisplayName("#2317 null 字面量忽略大小写（NULL/Null）")
    public void testNullLiteralCaseInsensitive() {
        assertNull(transformer.evaluate(recordWith(new LongColumn((Long) null)), 0, "=", "NULL"));
        assertNotNull(transformer.evaluate(recordWithLong(5L), 0, "=", "Null"));
        assertNull(transformer.evaluate(recordWithLong(5L), 0, "!=", "NULL"));
    }

    @Test
    @DisplayName("字符串列的 \"null\" 仍是普通字面量，不走 NULL 语义")
    public void testStringNullLiteralStaysLiteral() {
        // 字符串 "null" 与比较值 "null" 相等，被过滤（既有行为保持不变）
        assertNull(transformer.evaluate(recordWithString("null"), 0, "=", "null"));
        assertNotNull(transformer.evaluate(recordWithString("abc"), 0, "=", "null"));
        // 字符串列的 null 行 = "null" 被过滤（既有行为）
        assertNull(transformer.evaluate(recordWith(new StringColumn((String) null)), 0, "=", "null"));
    }

    // ------------------------------------------------------------------
    // 类型转换异常：非法数值比较值仍快速失败，且报错信息明确
    // ------------------------------------------------------------------

    @Test
    @DisplayName("数值列遇到无法解析的比较值报 TRANSFORMER_RUN_EXCEPTION 且信息明确")
    public void testInvalidNumericValueFailsFast() {
        DataXException e = assertThrows(DataXException.class,
                () -> transformer.evaluate(recordWithLong(5L), 0, "=", "abc"));
        assertEquals(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION, e.getErrorCode());
        assertTrue(e.getMessage().contains("abc"), "报错应包含非法比较值: " + e.getMessage());

        // 空串对数值列不是合法数字，同样快速失败（而不是被当成 null）
        assertEquals(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(recordWithLong(5L), 0, "=", "")).getErrorCode());
        assertEquals(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(recordWithDouble(1.5d), 0, ">", "abc")).getErrorCode());
    }

    // ------------------------------------------------------------------
    // 交互契约：按 columnIndex 取列，且不修改 Record
    // ------------------------------------------------------------------

    @Test
    @DisplayName("按 columnIndex 读取对应列，且过滤过程不修改 Record")
    public void testUsesColumnIndexAndDoesNotMutate() {
        Record record = mock(Record.class);
        when(record.getColumn(2)).thenReturn(new LongColumn(5L));

        Record kept = transformer.evaluate(record, 2, "=", "null");

        assertNotNull(kept);
        // 只按传入的 columnIndex=2 取列，且仅取一次
        verify(record, times(1)).getColumn(2);
        verify(record, times(1)).getColumn(anyInt());
        // 过滤过程不修改 Record
        verify(record, never()).setColumn(anyInt(), any(Column.class));
        verify(record, never()).addColumn(any(Column.class));
    }
}
