package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * dx_concat：按模板拼接字段值，@N 引用列，@@ 表示字面量 @，其他 token 为字面量。
 */
public class ConcatTransformerTest {

    private final ConcatTransformer transformer = new ConcatTransformer();

    private DefaultRecord recordWith(String... values) {
        DefaultRecord record = new DefaultRecord();
        for (String value : values) {
            record.addColumn(new StringColumn(value));
        }
        return record;
    }

    @Test
    @DisplayName("转换器名称固定为 dx_concat")
    public void testTransformerName() {
        assertEquals("dx_concat", transformer.getTransformerName());
    }

    @Test
    @DisplayName("用分隔符拼接两列到目标列")
    public void testConcatWithSeparator() {
        Record record = recordWith("DataX", "2026", "");
        assertSame(record, transformer.evaluate(record, 2, "@0", "-", "@1"));
        assertEquals("DataX-2026", record.getColumn(2).asString());
    }

    @Test
    @DisplayName("支持前缀、后缀和多个字面量")
    public void testConcatWithPrefixAndSuffix() {
        Record record = recordWith("DataX", "2026", "");
        transformer.evaluate(record, 2, "prefix-", "@0", "_", "@1", "-suffix");
        assertEquals("prefix-DataX_2026-suffix", record.getColumn(2).asString());
    }

    @Test
    @DisplayName("无分隔符直接拼接")
    public void testConcatWithoutSeparator() {
        Record record = recordWith("Data", "X", "");
        transformer.evaluate(record, 2, "@0", "@1");
        assertEquals("DataX", record.getColumn(2).asString());
    }

    @Test
    @DisplayName("目标列和源列相同时先取值再写回")
    public void testConcatIntoSourceColumn() {
        Record record = recordWith("DataX", "2026");
        transformer.evaluate(record, 0, "@0", "-", "@1");
        assertEquals("DataX-2026", record.getColumn(0).asString());
        assertEquals("2026", record.getColumn(1).asString());
    }

    @Test
    @DisplayName("null 值按空字符串参与拼接")
    public void testNullSourceValue() {
        Record record = new DefaultRecord();
        record.addColumn(new StringColumn((String) null));
        record.addColumn(new StringColumn("abc"));
        record.addColumn(new StringColumn(""));
        transformer.evaluate(record, 2, "@0", "-", "@1");
        assertEquals("-abc", record.getColumn(2).asString());
    }

    @Test
    @DisplayName("非字符串列使用 asString 参与拼接")
    public void testNonStringColumn() {
        Record record = new DefaultRecord();
        record.addColumn(new LongColumn(42L));
        record.addColumn(new StringColumn("x"));
        record.addColumn(new StringColumn(""));
        transformer.evaluate(record, 2, "@0", "-", "@1");
        assertEquals("42-x", record.getColumn(2).asString());
    }

    @Test
    @DisplayName("@@ 转义为字面量 @")
    public void testEscapedAt() {
        Record record = recordWith("abc", "");
        transformer.evaluate(record, 1, "@@home-", "@0");
        assertEquals("@home-abc", record.getColumn(1).asString());

        Record record2 = recordWith("abc");
        transformer.evaluate(record2, 0, "@@");
        assertEquals("@", record2.getColumn(0).asString());
    }

    @Test
    @DisplayName("非 @ 开头的字面量中的 @ 不转义")
    public void testAtInLiteral() {
        Record record = recordWith("abc", "");
        transformer.evaluate(record, 1, "email@", "@0");
        assertEquals("email@abc", record.getColumn(1).asString());
    }

    @Test
    @DisplayName("允许只写常量不引用列")
    public void testConstantOnly() {
        Record record = recordWith("old");
        transformer.evaluate(record, 0, "constant");
        assertEquals("constant", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("空字符串字面量合法")
    public void testEmptyLiteral() {
        Record record = recordWith("a", "b", "");
        transformer.evaluate(record, 2, "@0", "", "@1");
        assertEquals("ab", record.getColumn(2).asString());
    }

    @Test
    @DisplayName("validateParas 与 evaluate 使用同一参数数组时可复用解析结果")
    public void testValidateParasCache() {
        Object[] paras = new Object[]{2, "@0", "-", "@1"};
        transformer.validateParas(paras);

        Record record = recordWith("DataX", "2026", "");
        transformer.evaluate(record, paras);
        assertEquals("DataX-2026", record.getColumn(2).asString());
    }

    @Test
    @DisplayName("同一个实例切换模板时结果正确")
    public void testTemplateSwitch() {
        Record first = recordWith("a", "b", "");
        transformer.evaluate(first, 2, "@0", "@1");
        assertEquals("ab", first.getColumn(2).asString());

        Record second = recordWith("a", "b", "");
        transformer.evaluate(second, 2, "@1", "-", "@0");
        assertEquals("b-a", second.getColumn(2).asString());
    }

    @Test
    @DisplayName("参数个数不足时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testMissingTokens() {
        Record record = recordWith("a", "b");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0)).getErrorCode());
    }

    @Test
    @DisplayName("非法引用 token 报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testInvalidTokens() {
        Record record = recordWith("a", "b");
        for (String token : new String[]{"@", "@abc", "@-1", "@1.5", "@999999999999999999999"}) {
            assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                    assertThrows(DataXException.class,
                            () -> transformer.evaluate(record, 0, token)).getErrorCode(),
                    "token should be invalid: " + token);
        }
    }

    @Test
    @DisplayName("null token 报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testNullToken() {
        Record record = recordWith("a", "b");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, (String) null)).getErrorCode());
    }

    @Test
    @DisplayName("负目标列下标在启动校验时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testNegativeTargetColumn() {
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.validateParas(-1, "@0")).getErrorCode());
    }

    @Test
    @DisplayName("源列下标越界时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testSourceColumnOutOfRange() {
        Record record = recordWith("a", "b");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "@2")).getErrorCode());
    }

    @Test
    @DisplayName("目标列下标越界时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testTargetColumnOutOfRange() {
        Record record = recordWith("a", "b");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 2, "@0")).getErrorCode());
    }

    @Test
    @DisplayName("validateParas 遇到非法 token 报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testValidateParasInvalidToken() {
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.validateParas(0, "@abc")).getErrorCode());
    }
}
