package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.LongColumn;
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
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * dx_regex_replace：按 Java 正则表达式替换字段值中的全部匹配内容。
 */
public class RegexReplaceTransformerTest {

    private final RegexReplaceTransformer transformer = new RegexReplaceTransformer();

    private DefaultRecord recordWith(String value) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn(value));
        return record;
    }

    @Test
    @DisplayName("转换器名称固定为 dx_regex_replace")
    public void testTransformerName() {
        assertEquals("dx_regex_replace", transformer.getTransformerName());
    }

    @Test
    @DisplayName("默认替换全部匹配内容")
    public void testReplaceAll() {
        Record record = recordWith("a1b2c3");
        transformer.evaluate(record, 0, "\\d", "#");
        assertEquals("a#b#c#", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("支持捕获组引用")
    public void testCaptureGroups() {
        Record record = recordWith("13812345678");
        transformer.evaluate(record, 0, "(\\d{3})\\d{4}(\\d{4})", "$1****$2");
        assertEquals("138****5678", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("支持命名捕获组引用")
    public void testNamedCaptureGroup() {
        Record record = recordWith("area:010");
        transformer.evaluate(record, 0, "area:(?<code>\\d+)", "${code}-code");
        assertEquals("010-code", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("支持正则内联标志")
    public void testInlineFlags() {
        Record record = recordWith("AbcABC");
        transformer.evaluate(record, 0, "(?i)abc", "x");
        assertEquals("xx", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("非字符串列按 asString 转换并写回字符串列")
    public void testNonStringColumn() {
        Record record = new DefaultRecord();
        record.addColumn(new LongColumn(123456789L));
        transformer.evaluate(record, 0, "(\\d{3})\\d{3}(\\d{3})", "$1***$2");
        assertEquals("123***789", record.getColumn(0).asString());
        assertTrue(record.getColumn(0) instanceof StringColumn);
    }

    @Test
    @DisplayName("replacement 为空串时删除匹配内容")
    public void testEmptyReplacement() {
        Record record = recordWith("a1b2c3");
        transformer.evaluate(record, 0, "\\d", "");
        assertEquals("abc", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("只转换指定下标的列")
    public void testOnlyTargetColumn() {
        Record record = new DefaultRecord();
        record.addColumn(new StringColumn("a1"));
        record.addColumn(new StringColumn("b2"));
        transformer.evaluate(record, 1, "\\d", "#");
        assertEquals("a1", record.getColumn(0).asString());
        assertEquals("b#", record.getColumn(1).asString());
    }

    @Test
    @DisplayName("列下标越界时跳过")
    public void testColumnIndexOutOfRange() {
        Record record = recordWith("abc");
        assertSame(record, transformer.evaluate(record, 9, "a", "x"));
        assertEquals("abc", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("validateParas 可用于启动前校验")
    public void testValidateParas() {
        transformer.validateParas(0, "(\\d+)", "<$1>");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.validateParas(0, "", "x")).getErrorCode());
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.validateParas(0, "(", "x")).getErrorCode());
    }

    @Test
    @DisplayName("null 列被跳过")
    public void testNullValue() {
        Record record = new DefaultRecord();
        record.addColumn(new StringColumn((String) null));
        assertSame(record, transformer.evaluate(record, 0, "a", "b"));
        assertNull(record.getColumn(0).asString());
    }

    @Test
    @DisplayName("空字符串字段照常参与正则匹配")
    public void testEmptyStringValue() {
        Record record = recordWith("");
        transformer.evaluate(record, 0, "^$", "EMPTY");
        assertEquals("EMPTY", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("无匹配内容保持原值")
    public void testNoMatch() {
        Record record = recordWith("dataxTest");
        transformer.evaluate(record, 0, "\\d+", "#");
        assertEquals("dataxTest", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("同一个实例切换 pattern 时缓存不串用")
    public void testPatternCacheSwitch() {
        Record first = recordWith("abc");
        transformer.evaluate(first, 0, "a", "x");
        assertEquals("xbc", first.getColumn(0).asString());

        Record second = recordWith("abc");
        transformer.evaluate(second, 0, "b", "y");
        assertEquals("ayc", second.getColumn(0).asString());
    }

    @Test
    @DisplayName("参数个数错误报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testIllegalParameterCount() {
        Record record = recordWith("abc");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "a")).getErrorCode());
    }

    @Test
    @DisplayName("空 pattern 或 null pattern 报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testEmptyOrNullPattern() {
        Record record = recordWith("abc");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "", "x")).getErrorCode());
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, (String) null, "x")).getErrorCode());
    }

    @Test
    @DisplayName("replacement 为 null 报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testNullReplacement() {
        Record record = recordWith("abc");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "a", (String) null)).getErrorCode());
    }

    @Test
    @DisplayName("非法正则语法报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testInvalidRegex() {
        Record record = recordWith("abc");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "(", "x")).getErrorCode());
    }

    @Test
    @DisplayName("引用不存在的捕获组在运行期报 TRANSFORMER_RUN_EXCEPTION")
    public void testInvalidGroupReference() {
        Record record = recordWith("a");
        assertEquals(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "(a)", "$2")).getErrorCode());
    }
}
