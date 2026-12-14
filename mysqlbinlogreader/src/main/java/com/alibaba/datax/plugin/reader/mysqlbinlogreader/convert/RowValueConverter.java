package com.alibaba.datax.plugin.reader.mysqlbinlogreader.convert;

import com.alibaba.datax.common.element.BytesColumn;
import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.ColumnMeta;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.SchemaTracker;
import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;
import com.github.shyiko.mysql.binlog.event.deserialization.json.JsonBinary;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.Charset;
import java.sql.Time;
import java.text.SimpleDateFormat;
import java.util.BitSet;
import java.util.Date;
import java.util.TimeZone;
import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.EVENT_DESERIALIZE_ERROR;

/**
 * MySQL binlog 值 → DataX Column（技术方案 §5 类型映射表）。
 *
 * <p>前提：EventDeserializer 开了 CHAR_AND_BINARY_AS_BYTE_ARRAY 与 DATE_AND_TIME_AS_LONG_MICRO，
 * 字符串类拿原始字节（按列 charset 自行解码），时间类拿 long 微秒（避免 java.util.Date 丢精度）。
 *
 * <p>时间语义（库反编译核实）：DATETIME/DATE/TIME 的 long 是「字面量按 GMT 打包」的伪 epoch，
 * TIMESTAMP 的 long 是真 UTC epoch。DATETIME/DATE/TIME 按 JVM 默认时区还原字面量。
 */
public final class RowValueConverter {

    private final TimeZone timeZone;

    public RowValueConverter() {
        this(TimeZone.getDefault());
    }

    /** 可指定时区（单测用）；生产路径恒用 JVM 默认时区。 */
    RowValueConverter(TimeZone timeZone) {
        this.timeZone = timeZone;
    }

    /**
     * @param typeCode  TABLE_MAP 的列类型码
     * @param meta      列元数据（unsigned/charset/名字）
     * @param value     库反序列化产物（可能 null）
     * @param enumSetValues 该列的 ENUM/SET 字符串表（非 ENUM/SET 列传 null）
     * @param bitLength BIT 列的位数（TABLE_MAP metadata），其它列忽略
     */
    public Column convert(int typeCode, ColumnMeta meta, Serializable value,
                          String[] enumSetValues, int bitLength) {
        if (value == null) {
            return new StringColumn((String) null);
        }
        ColumnType type = ColumnType.byCode(typeCode & 0xFF);
        if (type == null) {
            throw DataXException.asDataXException(EVENT_DESERIALIZE_ERROR, String.format(
                    "列 [%s] 的类型码 [%d] 无法识别.", meta.getName(), typeCode));
        }
        switch (type) {
            case TINY:
            case SHORT:
            case LONG:
            case INT24:
            case YEAR:
                return new LongColumn(((Number) value).longValue());
            case LONGLONG:
                if (meta.isUnsigned()) {
                    // 库对 unsigned BIGINT 可能给 Long（回绕负值）或 byte[]（INTEGER_AS_BYTE_ARRAY 未开时 Long）
                    return new StringColumn(unsignedBigint(value).toString());
                }
                return new LongColumn(((Number) value).longValue());
            case FLOAT:
            case DOUBLE: {
                double d = ((Number) value).doubleValue();
                if (Double.isNaN(d) || Double.isInfinite(d)) {
                    throw DataXException.asDataXException(EVENT_DESERIALIZE_ERROR, String.format(
                            "列 [%s] 的浮点值 [%s] 无法进入 DataX DoubleColumn.", meta.getName(), value));
                }
                return new DoubleColumn(d);
            }
            case DECIMAL:
            case NEWDECIMAL:
                return new StringColumn(((BigDecimal) value).toPlainString());
            case BIT: {
                if (bitLength <= 1) {
                    long v = value instanceof BitSet ? (((BitSet) value).length() == 0 ? 0L : 1L)
                            : ((Number) value).longValue();
                    return new LongColumn(v);
                }
                byte[] bytes = value instanceof BitSet ? ((BitSet) value).toByteArray() : toBytes(value);
                return new BytesColumn(bytes);
            }
            case STRING:
            case VARCHAR:
            case VAR_STRING:
                // CHAR/VARCHAR/BINARY/VARBINARY：char 族按列 charset 解码，binary 族原样字节
                if (meta.isBinary() || meta.getCharset() == null || "binary".equalsIgnoreCase(meta.getCharset())) {
                    return new BytesColumn(toBytes(value));
                }
                return new StringColumn(decode(toBytes(value), meta));
            case TINY_BLOB:
            case MEDIUM_BLOB:
            case LONG_BLOB:
            case BLOB:
                if (meta.getCharset() == null || "binary".equalsIgnoreCase(meta.getCharset())) {
                    return new BytesColumn(toBytes(value));
                }
                return new StringColumn(decode(toBytes(value), meta));
            case ENUM:
                return new StringColumn(enumLiteral(enumSetValues, ((Number) value).intValue(), meta));
            case SET:
                return new StringColumn(setLiteral(enumSetValues, ((Number) value).longValue(), meta));
            case JSON:
                try {
                    return new StringColumn(JsonBinary.parseAsString(toBytes(value)));
                } catch (Exception e) {
                    throw DataXException.asDataXException(EVENT_DESERIALIZE_ERROR, String.format(
                            "列 [%s] 的 JSON binary 解析失败.", meta.getName()), e);
                }
            case DATE:
            case NEWDATE: {
                // 伪 epoch（字面量按 GMT 打包）→ 按 timeZone 还原为当地 00:00:00
                long pseudoMillis = ((Number) value).longValue() / 1000;
                long realMillis = pseudoToZoned(pseudoMillis);
                return new DateColumn(new java.sql.Date(realMillis));
            }
            case DATETIME:
            case DATETIME_V2: {
                long pseudoMillis = ((Number) value).longValue() / 1000; // 微秒→毫秒截断
                long realMillis = pseudoToZoned(pseudoMillis);
                return new DateColumn(new Date(realMillis));
            }
            case TIMESTAMP:
            case TIMESTAMP_V2: {
                long millis = ((Number) value).longValue() / 1000; // 真 UTC epoch 微秒
                return new DateColumn(new Date(millis));
            }
            case TIME:
            case TIME_V2: {
                long micros = ((Number) value).longValue();
                // TIME 可为负 / 超 24h，DateColumn(TIME) 表达不了 → 字符串 HH:mm:ss[.ffffff]
                return new StringColumn(formatTime(micros));
            }
            case GEOMETRY:
                return new BytesColumn(toBytes(value));
            case NULL:
                return new StringColumn((String) null);
            default:
                throw DataXException.asDataXException(EVENT_DESERIALIZE_ERROR, String.format(
                        "列 [%s] 的类型 [%s] 暂不支持.", meta.getName(), type));
        }
    }

    /** unsigned BIGINT：Long 回绕负值 → 2^64 补码还原；BigInteger/byte[] 直转。 */
    static BigInteger unsignedBigint(Serializable value) {
        if (value instanceof BigInteger) {
            return (BigInteger) value;
        }
        if (value instanceof Long || value instanceof Integer) {
            long v = ((Number) value).longValue();
            if (v >= 0) {
                return BigInteger.valueOf(v);
            }
            return BigInteger.valueOf(v).add(BigInteger.ONE.shiftLeft(64));
        }
        if (value instanceof byte[]) {
            return new BigInteger(1, (byte[]) value);
        }
        throw DataXException.asDataXException(EVENT_DESERIALIZE_ERROR, String.format(
                "unsigned BIGINT 值形态 [%s] 无法识别.", value.getClass().getName()));
    }

    /** 伪 epoch（GMT 字面量）→ 目标时区同一字面量的真 epoch。 */
    long pseudoToZoned(long pseudoMillis) {
        // GMT 下渲染出字面量各字段，再按目标时区组装
        java.util.Calendar gmt = java.util.Calendar.getInstance(TimeZone.getTimeZone("GMT"));
        gmt.setTimeInMillis(pseudoMillis);
        java.util.Calendar zoned = java.util.Calendar.getInstance(timeZone);
        zoned.clear();
        zoned.set(gmt.get(java.util.Calendar.YEAR), gmt.get(java.util.Calendar.MONTH),
                gmt.get(java.util.Calendar.DAY_OF_MONTH), gmt.get(java.util.Calendar.HOUR_OF_DAY),
                gmt.get(java.util.Calendar.MINUTE), gmt.get(java.util.Calendar.SECOND));
        zoned.set(java.util.Calendar.MILLISECOND, gmt.get(java.util.Calendar.MILLISECOND));
        return zoned.getTimeInMillis();
    }

    /** TIME 微秒（可负、可超 24h）→ HH:mm:ss[.ffffff]。 */
    static String formatTime(long micros) {
        boolean negative = micros < 0;
        long abs = Math.abs(micros);
        long hours = abs / 3_600_000_000L;
        long minutes = (abs % 3_600_000_000L) / 60_000_000L;
        long seconds = (abs % 60_000_000L) / 1_000_000L;
        long fraction = abs % 1_000_000L;
        StringBuilder sb = new StringBuilder();
        if (negative) {
            sb.append('-');
        }
        sb.append(String.format("%02d:%02d:%02d", hours, minutes, seconds));
        if (fraction > 0) {
            sb.append('.').append(String.format("%06d", fraction));
        }
        return sb.toString();
    }

    static String enumLiteral(String[] values, int index, ColumnMeta meta) {
        if (values == null || index < 1 || index > values.length) {
            // ENUM 索引 0 是空串错误值
            if (index == 0) {
                return "";
            }
            throw DataXException.asDataXException(EVENT_DESERIALIZE_ERROR, String.format(
                    "ENUM 列 [%s] 索引 [%d] 超出字符串表范围.", meta.getName(), index));
        }
        return values[index - 1];
    }

    static String setLiteral(String[] values, long bitmap, ColumnMeta meta) {
        if (values == null) {
            throw DataXException.asDataXException(EVENT_DESERIALIZE_ERROR, String.format(
                    "SET 列 [%s] 缺少字符串表（TABLE_MAP 元数据）.", meta.getName()));
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < values.length && i < 64; i++) {
            if ((bitmap & (1L << i)) != 0) {
                if (sb.length() > 0) {
                    sb.append(',');
                }
                sb.append(values[i]);
            }
        }
        return sb.toString();
    }

    private String decode(byte[] bytes, ColumnMeta meta) {
        Charset charset = SchemaTracker.resolveCharset(meta);
        if (charset == null) {
            charset = Charset.forName("UTF-8");
        }
        return new String(bytes, charset);
    }

    static byte[] toBytes(Serializable value) {
        if (value instanceof byte[]) {
            return (byte[]) value;
        }
        if (value instanceof String) {
            return ((String) value).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        }
        throw DataXException.asDataXException(EVENT_DESERIALIZE_ERROR, String.format(
                "期望字节形态的值实际是 [%s].", value.getClass().getName()));
    }

    /** date 列显式 format 输出 string 时用（用户列对象 type=string + format）。 */
    public String formatDate(Date date, String format) {
        SimpleDateFormat sdf = new SimpleDateFormat(format);
        sdf.setTimeZone(timeZone);
        return sdf.format(date);
    }

    /** TIME 字符串→DateColumn(TIME) 的强转辅助（用户显式 type=date 时）。 */
    public Time parseTime(String text) {
        try {
            return Time.valueOf(text);
        } catch (IllegalArgumentException e) {
            throw DataXException.asDataXException(EVENT_DESERIALIZE_ERROR, String.format(
                    "TIME 值 [%s] 无法转为 date 类型（负值/超 24h 不支持）.", text));
        }
    }
}