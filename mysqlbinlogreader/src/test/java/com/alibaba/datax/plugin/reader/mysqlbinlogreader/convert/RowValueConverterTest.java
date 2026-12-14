package com.alibaba.datax.plugin.reader.mysqlbinlogreader.convert;

import com.alibaba.datax.common.element.BytesColumn;
import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.convert.RowValueConverter;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.ColumnMeta;
import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.BitSet;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 类型映射表逐项（技术方案 §5）。 */
public class RowValueConverterTest {

    private final RowValueConverter converter = new RowValueConverter(java.util.TimeZone.getTimeZone("Asia/Shanghai"));

    private static ColumnMeta meta(String name, String dataType, String columnType, String charset) {
        return new ColumnMeta(name, dataType, columnType, charset, false);
    }

    private Column convert(ColumnType type, ColumnMeta m, java.io.Serializable v) {
        return converter.convert(type.getCode(), m, v, null, 1);
    }

    @Test
    public void nullValue() {
        Column c = convert(ColumnType.LONG, meta("id", "int", "int(11)", null), null);
        assertNull(c.getRawData());
    }

    @Test
    public void intTypes() {
        assertEquals(42L, convert(ColumnType.LONG, meta("id", "int", "int", null), 42).asLong().longValue());
        assertEquals(7L, convert(ColumnType.TINY, meta("t", "tinyint", "tinyint", null), (byte) 7).asLong().longValue());
        assertEquals(2024L, convert(ColumnType.YEAR, meta("y", "year", "year", null), 2024).asLong().longValue());
    }

    @Test
    public void signedBigint() {
        Column c = convert(ColumnType.LONGLONG, meta("b", "bigint", "bigint(20)", null), -9007199254740993L);
        assertTrue(c instanceof LongColumn);
        assertEquals(-9007199254740993L, c.asLong().longValue());
    }

    @Test
    public void unsignedBigintFromString() {
        // Long 回绕负值（-1 = 2^64-1）
        Column c = convert(ColumnType.LONGLONG, meta("b", "bigint", "bigint(20) unsigned", null), -1L);
        assertTrue(c instanceof StringColumn);
        assertEquals("18446744073709551615", c.asString());
        // 正常正数
        assertEquals("9223372036854775808",
                convert(ColumnType.LONGLONG, meta("b", "bigint", "bigint unsigned", null),
                        BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE)).asString());
    }

    @Test
    public void decimalAsStringPlain() {
        Column c = convert(ColumnType.NEWDECIMAL, meta("d", "decimal", "decimal(20,6)", null),
                new BigDecimal("12345678901234.567890"));
        assertTrue(c instanceof StringColumn);
        assertEquals("12345678901234.567890", c.asString());
    }

    @Test
    public void doubleNanFails() {
        assertThrows(DataXException.class, () ->
                convert(ColumnType.DOUBLE, meta("d", "double", "double", null), Double.NaN));
    }

    @Test
    public void varcharDecodedByCharset() {
        ColumnMeta utf8 = meta("s", "varchar", "varchar(64)", "utf8mb4");
        Column c = convert(ColumnType.VAR_STRING, utf8, "中文".getBytes(StandardCharsets.UTF_8));
        assertEquals("中文", c.asString());
        ColumnMeta gbk = meta("s", "varchar", "varchar(64)", "gbk");
        byte[] gbkBytes = "中文".getBytes(java.nio.charset.Charset.forName("GBK"));
        assertEquals("中文", convert(ColumnType.VAR_STRING, gbk, gbkBytes).asString());
    }

    @Test
    public void binaryAsBytes() {
        ColumnMeta bin = meta("b", "varbinary", "varbinary(64)", "binary");
        Column c = convert(ColumnType.VAR_STRING, bin, new byte[]{1, 2, 3});
        assertTrue(c instanceof BytesColumn);
        assertArrayEquals(new byte[]{1, 2, 3}, c.asBytes());
    }

    @Test
    public void blobTextVsBinary() {
        ColumnMeta text = meta("t", "text", "text", "utf8mb4");
        assertEquals("hi", convert(ColumnType.BLOB, text, "hi".getBytes(StandardCharsets.UTF_8)).asString());
        ColumnMeta blob = meta("b", "blob", "blob", null);
        assertTrue(convert(ColumnType.BLOB, blob, new byte[]{9}) instanceof BytesColumn);
    }

    @Test
    public void enumLiteral() {
        ColumnMeta e = meta("e", "enum", "enum('a','b')", "utf8mb4");
        Column c = converter.convert(ColumnType.ENUM.getCode(), e, 2, new String[]{"a", "b"}, 1);
        assertEquals("b", c.asString());
        // 索引 0 = 空串错误值
        assertEquals("", converter.convert(ColumnType.ENUM.getCode(), e, 0, new String[]{"a", "b"}, 1).asString());
    }

    @Test
    public void setLiteral() {
        ColumnMeta s = meta("s", "set", "set('a','b','c')", "utf8mb4");
        Column c = converter.convert(ColumnType.SET.getCode(), s, 5L, new String[]{"a", "b", "c"}, 1);
        assertEquals("a,c", c.asString());
    }

    @Test
    public void bitSingleAsLong() {
        ColumnMeta b = meta("b", "bit", "bit(1)", null);
        BitSet one = new BitSet();
        one.set(0);
        assertEquals(1L, converter.convert(ColumnType.BIT.getCode(), b, one, null, 1).asLong().longValue());
        assertEquals(0L, converter.convert(ColumnType.BIT.getCode(), b, new BitSet(), null, 1).asLong().longValue());
    }

    @Test
    public void bitMultiAsBytes() {
        ColumnMeta b = meta("b", "bit", "bit(16)", null);
        BitSet bits = new BitSet();
        bits.set(0);
        bits.set(8);
        assertTrue(converter.convert(ColumnType.BIT.getCode(), b, bits, null, 16) instanceof BytesColumn);
    }

    @Test
    public void timestampUtcEpoch() {
        // TIMESTAMP：真 UTC epoch 微秒 → 毫秒
        ColumnMeta ts = meta("ts", "timestamp", "timestamp", null);
        long micros = 1765382400000000L; // 2025-12-10T16:00:00Z 附近
        Column c = convert(ColumnType.TIMESTAMP_V2, ts, micros);
        assertTrue(c instanceof DateColumn);
        assertEquals(1765382400000L, c.asDate().getTime());
    }

    @Test
    public void datetimePseudoEpochRestoredByTimeZone() {
        // DATETIME '2026-12-12 08:00:00' 被库按 GMT 打包成伪 epoch
        java.util.Calendar gmt = java.util.Calendar.getInstance(java.util.TimeZone.getTimeZone("GMT"));
        gmt.clear();
        gmt.set(2026, java.util.Calendar.DECEMBER, 12, 8, 0, 0);
        long pseudoMicros = gmt.getTimeInMillis() * 1000L;
        ColumnMeta dt = meta("dt", "datetime", "datetime", null);
        Column c = convert(ColumnType.DATETIME_V2, dt, pseudoMicros);
        // Asia/Shanghai 的 2026-12-12 08:00:00 = UTC 00:00:00
        java.util.Calendar sh = java.util.Calendar.getInstance(java.util.TimeZone.getTimeZone("Asia/Shanghai"));
        sh.setTime(c.asDate());
        assertEquals(2026, sh.get(java.util.Calendar.YEAR));
        assertEquals(java.util.Calendar.DECEMBER, sh.get(java.util.Calendar.MONTH));
        assertEquals(12, sh.get(java.util.Calendar.DAY_OF_MONTH));
        assertEquals(8, sh.get(java.util.Calendar.HOUR_OF_DAY));
    }

    @Test
    public void timeNegativeAsString() {
        ColumnMeta t = meta("t", "time", "time", null);
        assertEquals("-01:30:00", convert(ColumnType.TIME_V2, t, -5400_000_000L).asString());
        assertEquals("25:00:01", convert(ColumnType.TIME_V2, t, 90001_000_000L).asString());
        assertEquals("08:30:00.123456", convert(ColumnType.TIME_V2, t, 30600_123_456L).asString());
    }

    @Test
    public void jsonBinaryParsed() throws Exception {
        // MySQL JSON binary small object {"a": true}（已经库实测验证的字节布局）：
        // type(1) + count(2) + size(2) + keyEntry[offset(2),len(2)] + valueEntry[literal(1),inline(2)] + key(1)
        byte[] proper = new byte[]{
                0x00,                   // small object
                0x01, 0x00,             // element count = 1
                0x0C, 0x00,             // object size = 12（不含 type 字节）
                0x0B, 0x00, 0x01, 0x00, // key entry: offset 11, len 1
                0x04, 0x01, 0x00,       // value entry: literal, inline 1 = true
                'a'
        };
        ColumnMeta j = meta("j", "json", "json", null);
        Column c = convert(ColumnType.JSON, j, proper);
        assertTrue(c.asString().contains("\"a\""), c.asString());
        assertTrue(c.asString().contains("true"), c.asString());
    }

    @Test
    public void geometryAsBytes() {
        ColumnMeta g = meta("g", "geometry", "geometry", null);
        assertTrue(convert(ColumnType.GEOMETRY, g, new byte[]{0, 1}) instanceof BytesColumn);
    }
}