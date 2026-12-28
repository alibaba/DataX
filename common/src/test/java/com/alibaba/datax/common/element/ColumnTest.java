package com.alibaba.datax.common.element;

import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.Charset;
import java.util.Arrays;
import java.util.Date;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Column 是 DataX 数据模型的核心：Reader 产出的每一列都要经过这里的类型转换才能落到 Writer。
 * 这里覆盖常见的类型互转、null 语义以及"不支持/溢出"时的错误码。
 */
public class ColumnTest {

    @BeforeAll
    public static void initColumnCast() {
        // ColumnCast 里的日期/字节格式化器依赖配置初始化，未初始化时 asDate/asString 会直接失败
        ColumnCast.bind(Configuration.newDefault());
    }

    @Test
    @DisplayName("StringColumn 支持数值、布尔、日期、字节之间的转换")
    public void testStringColumnConversions() {
        StringColumn column = new StringColumn("123");
        assertEquals("123", column.asString());
        assertEquals(Long.valueOf(123L), column.asLong());
        assertEquals(Long.valueOf(123L), column.asBigInteger().longValue());
        assertEquals(123.0d, column.asDouble(), 0.0001d);
        assertEquals(new BigDecimal("123"), column.asBigDecimal());
        assertEquals(3, column.getByteSize());
        assertEquals(Column.Type.STRING, column.getType());

        assertEquals(Boolean.TRUE, new StringColumn("TRUE").asBoolean());
        assertEquals(Boolean.FALSE, new StringColumn("false").asBoolean());
    }

    @Test
    @DisplayName("StringColumn 的数值特殊值：NaN/Infinity 只能转 Double")
    public void testStringColumnSpecialDoubleValues() {
        assertTrue(new StringColumn("NaN").asDouble().isNaN());
        assertEquals(Double.POSITIVE_INFINITY, new StringColumn("Infinity").asDouble(), 0.0d);
        assertEquals(Double.NEGATIVE_INFINITY, new StringColumn("-Infinity").asDouble(), 0.0d);

        DataXException e = assertThrows(DataXException.class, () -> new StringColumn("NaN").asLong());
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT, e.getErrorCode());
    }

    @Test
    @DisplayName("非法转换与溢出统一抛 CONVERT_NOT_SUPPORT")
    public void testStringColumnInvalidConversion() {
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> new StringColumn("abc").asLong()).getErrorCode());
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> new StringColumn("true").asLong()).getErrorCode());
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> new StringColumn("yes").asBoolean()).getErrorCode());
        // 超出 Long 范围
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class,
                        () -> new StringColumn("9223372036854775808").asLong()).getErrorCode());
        // 超出 Double 范围属于溢出，而不是类型不支持
        assertEquals(CommonErrorCode.CONVERT_OVER_FLOW,
                assertThrows(DataXException.class,
                        () -> new StringColumn("1E+400").asDouble()).getErrorCode());
    }

    @Test
    @DisplayName("StringColumn 日期转换支持默认格式与自定义格式")
    public void testStringColumnDate() {
        // 默认时区为 GMT+8，因此字符串时间按东八区解析
        Date date = new StringColumn("2021-01-01 08:00:00").asDate();
        assertEquals(1609459200000L, date.getTime());
        assertEquals(1609430400000L, new StringColumn("2021-01-01").asDate("yyyy-MM-dd").getTime());
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> new StringColumn("not-a-date").asDate()).getErrorCode());
    }

    @Test
    @DisplayName("内置格式只匹配前缀时，优先使用能完整解析时间的扩展格式")
    public void testStringColumnDateWithExtraFormats() {
        Configuration config = Configuration.newDefault();
        config.set("common.column.extraFormats", Arrays.asList(
                "yyyy-MM-dd HH:mm:ss.SSS", "yyyy-MM-dd'T'HH:mm:ssXXX"));
        ColumnCast.bind(config);
        try {
            assertAll(
                    () -> assertEquals(1609459200123L, new StringColumn("2021-01-01 08:00:00.123").asDate().getTime()),
                    () -> assertEquals(1609459200000L, new StringColumn("2021-01-01T00:00:00Z").asDate().getTime()),
                    // 没有完整匹配时，保留原有的前缀解析行为。
                    () -> assertEquals(1609459200000L, new StringColumn("2021-01-01 08:00:00+08:00").asDate().getTime()));
        } finally {
            initColumnCast();
        }
    }

    @Test
    @DisplayName("StringColumn 可转为 UTF-8 字节")
    public void testStringColumnBytes() {
        assertArrayEquals("datax".getBytes(Charset.forName("UTF-8")),
                new StringColumn("datax").asBytes());
    }

    @Test
    @DisplayName("LongColumn 构造与各类型转换")
    public void testLongColumn() {
        LongColumn column = new LongColumn("100");
        assertEquals("100", column.asString());
        assertEquals(Long.valueOf(100L), column.asLong());
        assertEquals(100.0d, column.asDouble(), 0.0001d);
        assertEquals(Boolean.TRUE, column.asBoolean());
        assertEquals(BigInteger.valueOf(100), column.asBigInteger());
        assertEquals(Column.Type.LONG, column.getType());

        assertEquals(Boolean.FALSE, new LongColumn(0).asBoolean());
        assertEquals(new Date(1000L), new LongColumn(1000L).asDate());
        assertNull(new LongColumn((Long) null).asLong());

        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> new LongColumn("not-number")).getErrorCode());
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> new LongColumn("1").asBytes()).getErrorCode());
    }

    @Test
    @DisplayName("DoubleColumn 保留原始字符串，对其非法类型转换直接报错")
    public void testDoubleColumn() {
        DoubleColumn column = new DoubleColumn("1.25");
        assertEquals("1.25", column.asString());
        assertEquals(1.25d, column.asDouble(), 0.0001d);
        assertEquals(Long.valueOf(1L), column.asLong());
        assertEquals(new BigDecimal("1.25"), column.asBigDecimal());
        assertEquals(Column.Type.DOUBLE, column.getType());

        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> column.asBoolean()).getErrorCode());
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> column.asDate()).getErrorCode());
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> new DoubleColumn("abc")).getErrorCode());
    }

    @Test
    @DisplayName("DoubleColumn 的 NaN/Infinity/-Infinity 可以转回 Double")
    public void testDoubleColumnSpecialValues() {
        assertTrue(new DoubleColumn("NaN").asDouble().isNaN());
        assertEquals(Double.POSITIVE_INFINITY, new DoubleColumn("Infinity").asDouble(), 0.0d);
        assertEquals(Double.NEGATIVE_INFINITY, new DoubleColumn("-Infinity").asDouble(), 0.0d);
        assertEquals(Double.POSITIVE_INFINITY, new DoubleColumn("infinity").asDouble(), 0.0d);

        assertTrue(new DoubleColumn(Double.NaN).asDouble().isNaN());
        assertEquals("Infinity", new DoubleColumn(Double.POSITIVE_INFINITY).asString());
        assertEquals(Double.POSITIVE_INFINITY, new DoubleColumn(Double.POSITIVE_INFINITY).asDouble(), 0.0d);
        assertEquals(Double.NEGATIVE_INFINITY, new DoubleColumn(Double.NEGATIVE_INFINITY).asDouble(), 0.0d);
        assertTrue(new DoubleColumn(Float.NaN).asDouble().isNaN());
        assertEquals(Double.POSITIVE_INFINITY, new DoubleColumn(Float.POSITIVE_INFINITY).asDouble(), 0.0d);

        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> new DoubleColumn("Infinity").asLong()).getErrorCode());
    }

    @Test
    @DisplayName("BoolColumn 转为 1/0，且不能转为日期或字节")
    public void testBoolColumn() {
        BoolColumn column = new BoolColumn("true");
        assertEquals(Boolean.TRUE, column.asBoolean());
        assertEquals("true", column.asString());
        assertEquals(Long.valueOf(1L), column.asLong());
        assertEquals(1.0d, column.asDouble(), 0.0001d);
        assertEquals(Column.Type.BOOL, column.getType());

        assertEquals(Long.valueOf(0L), new BoolColumn("false").asLong());
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> column.asDate()).getErrorCode());
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> new BoolColumn("not-bool")).getErrorCode());
    }

    @Test
    @DisplayName("DateColumn 以毫秒时间戳存储，asString 使用配置的时区格式")
    public void testDateColumn() {
        long stamp = 1609459200000L; // 2021-01-01 08:00:00 GMT+8
        DateColumn column = new DateColumn(stamp);
        assertEquals(Long.valueOf(stamp), column.asLong());
        assertEquals(new Date(stamp), column.asDate());
        assertEquals("2021-01-01 08:00:00", column.asString());
        assertEquals(8, column.getByteSize());
        assertEquals(Column.Type.DATE, column.getType());

        assertEquals("2021-01-01", new DateColumn(new java.sql.Date(stamp)).asString());
        assertEquals("08:00:00", new DateColumn(new java.sql.Time(stamp)).asString());
        assertNull(new DateColumn((Long) null).asDate());
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> column.asBytes()).getErrorCode());
    }

    @Test
    @DisplayName("BytesColumn 保留字节内容并支持转字符串")
    public void testBytesColumn() {
        byte[] raw = "datax-bytes".getBytes(Charset.forName("UTF-8"));
        BytesColumn column = new BytesColumn(raw);
        assertArrayEquals(raw, column.asBytes());
        assertEquals("datax-bytes", column.asString());
        assertEquals(raw.length, column.getByteSize());
        assertEquals(Column.Type.BYTES, column.getType());

        assertNull(new BytesColumn(null).asBytes());
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> column.asLong()).getErrorCode());
        assertEquals(CommonErrorCode.CONVERT_NOT_SUPPORT,
                assertThrows(DataXException.class, () -> column.asDouble()).getErrorCode());
    }

    @Test
    @DisplayName("空列按 String/Long 语义返回 null")
    public void testNullColumns() {
        Column[] nullColumns = new Column[]{
                new StringColumn(), new LongColumn((Long) null), new DoubleColumn(),
                new BoolColumn(), new DateColumn(), new BytesColumn()};
        for (Column column : nullColumns) {
            assertNull(column.asString(), column.getClass().getSimpleName());
            if (!(column instanceof BytesColumn)) {
                // BytesColumn 明确不支持转 Long，即使值为空也会报错
                assertNull(column.asLong(), column.getClass().getSimpleName());
            }
        }
        assertNull(new StringColumn().asDouble());
        assertNull(new LongColumn((Long) null).asDouble());
        assertNull(new DoubleColumn().asDouble());
        assertNull(new BoolColumn().asDouble());
        assertNull(new BytesColumn().asBytes());
        assertNull(new StringColumn().asDate());
        assertNull(new LongColumn((Long) null).asDate());
        assertNull(new DateColumn().asDate());
        // BoolColumn 的 byteSize 固定为 1，其余空列按长度计算为 0
        assertEquals(1, new BoolColumn().getByteSize());
        assertEquals(0, new StringColumn().getByteSize());
    }

    @Test
    @DisplayName("toString 输出 JSON，便于排查脏数据")
    public void testToStringIsJson() {
        String json = new StringColumn("v").toString();
        assertTrue(json.contains("\"type\""));
        assertTrue(json.contains("\"rawData\""));
    }
}