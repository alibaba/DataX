package com.alibaba.datax.plugin.writer.paimonwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BinaryType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TimeType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.TinyIntType;
import org.apache.paimon.types.VarBinaryType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.DateTimeUtils;

import java.math.BigDecimal;
import java.sql.Date;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;

import static com.alibaba.datax.plugin.writer.paimonwriter.PaimonWriterErrorCode.PAIMON_TYPE_ERROR;
import static com.alibaba.datax.plugin.writer.paimonwriter.PaimonWriterErrorCode.PAIMON_WRITE_ERROR;

/**
 * 按 Paimon 表的实际 schema 把 DataX Record 转成 GenericRow。
 * 转换依据是表结构，不是作业里写的 column 配置，避免两边不一致时静默写错类型。
 */
public class PaimonRowConverter {

    private final RowType rowType;
    private final List<FieldConverter> converters;

    private PaimonRowConverter(RowType rowType, List<FieldConverter> converters) {
        this.rowType = rowType;
        this.converters = converters;
    }

    public static PaimonRowConverter create(RowType rowType) {
        List<FieldConverter> converters = new ArrayList<>(rowType.getFieldCount());
        for (int i = 0; i < rowType.getFieldCount(); i++) {
            converters.add(createConverter(rowType.getTypeAt(i), rowType.getFieldNames().get(i)));
        }
        return new PaimonRowConverter(rowType, converters);
    }

    public GenericRow convert(Record record) {
        int fieldCount = rowType.getFieldCount();
        if (record.getColumnNumber() != fieldCount) {
            throw DataXException.asDataXException(PAIMON_WRITE_ERROR,
                    String.format("reader 输出的列数(%s)与 Paimon 表的列数(%s)不一致，请检查 column 配置。",
                            record.getColumnNumber(), fieldCount));
        }
        GenericRow row = new GenericRow(fieldCount);
        for (int i = 0; i < fieldCount; i++) {
            Column column = record.getColumn(i);
            try {
                row.setField(i, isNull(column) ? null : converters.get(i).convert(column));
            } catch (Exception e) {
                // 不区分是不是 DataXException：asDataXException 遇到 DataXException 会原样透传，
                // 反而丢掉列定位信息；这里自己 new 一个，把原始异常作为 cause 带上。
                throw new DataXException(PAIMON_WRITE_ERROR,
                        String.format("第 %s 列(name=%s, targetType=%s)转换失败：%s",
                                i, rowType.getFieldNames().get(i), rowType.getTypeAt(i), e.getMessage()));
            }
        }
        return row;
    }

    private static boolean isNull(Column column) {
        return column == null
                || column.getRawData() == null
                || column.getType() == Column.Type.NULL;
    }

    private static FieldConverter createConverter(DataType type, String fieldName) {
        if (type instanceof TinyIntType) {
            return column -> checkRange(column, Byte.MIN_VALUE, Byte.MAX_VALUE, "tinyint");
        }
        if (type instanceof SmallIntType) {
            return column -> checkRange(column, Short.MIN_VALUE, Short.MAX_VALUE, "smallint");
        }
        if (type instanceof IntType) {
            return column -> checkRange(column, Integer.MIN_VALUE, Integer.MAX_VALUE, "int");
        }
        if (type instanceof BigIntType) {
            return Column::asLong;
        }
        if (type instanceof FloatType) {
            return column -> column.asDouble().floatValue();
        }
        if (type instanceof DoubleType) {
            return Column::asDouble;
        }
        if (type instanceof BooleanType) {
            return Column::asBoolean;
        }
        if (type instanceof VarCharType || type instanceof CharType) {
            int maxLength = type instanceof CharType
                    ? ((CharType) type).getLength() : ((VarCharType) type).getLength();
            return column -> {
                String value = column.asString();
                if (value != null && value.length() > maxLength) {
                    throw new ArithmeticException(String.format(
                            "值长度 %d 超出列长度 %s（列名为 %s）。", value.length(), maxLength, fieldName));
                }
                return BinaryString.fromString(value);
            };
        }
        if (type instanceof DecimalType) {
            DecimalType decimalType = (DecimalType) type;
            return column -> {
                BigDecimal decimal = column.asBigDecimal();
                if (decimal == null) {
                    return null;
                }
                // Paimon 的 fromBigDecimal 在精度超出时**返回 null**（见 Decimal.fromBigDecimal 的字节码）。
                // 直接返回会把整列静默写成 NULL，这里必须显式报错。
                Decimal converted = Decimal.fromBigDecimal(decimal,
                        decimalType.getPrecision(), decimalType.getScale());
                if (converted == null) {
                    throw new ArithmeticException(String.format(
                            "值 %s 超出列精度 decimal(%d,%d)。",
                            decimal, decimalType.getPrecision(), decimalType.getScale()));
                }
                return converted;
            };
        }
        if (type instanceof DateType) {
            // Paimon 的 DATE 是 epoch day（int）
            return column -> DateTimeUtils.toInternal(new Date(column.asDate().getTime()).toLocalDate());
        }
        if (type instanceof TimeType) {
            return column -> DateTimeUtils.toInternal(LocalTime.parse(column.asString()));
        }
        if (type instanceof TimestampType) {
            // TIMESTAMP 无时区：必须按本地墙钟写入。
            // fromEpochMillis 是 UTC 语义（Paimon 的 toLocalDateTime 用 millisecond / 86400000 拆天），
            // 在非 UTC 时区会把整列时间写偏移；fromLocalDateTime 才是 Paimon 的 SQL TIMESTAMP 语义。
            return column -> Timestamp.fromLocalDateTime(
                    new java.sql.Timestamp(column.asDate().getTime()).toLocalDateTime());
        }
        if (type instanceof LocalZonedTimestampType) {
            // TIMESTAMP_LTZ 存的是瞬时（epoch 毫秒），这里才用 fromEpochMillis。
            return column -> Timestamp.fromEpochMillis(column.asDate().getTime());
        }
        if (type instanceof BinaryType || type instanceof VarBinaryType) {
            return Column::asBytes;
        }
        throw DataXException.asDataXException(PAIMON_TYPE_ERROR,
                String.format("列 [%s] 的类型 [%s] 暂不支持写入。", fieldName, type));
    }

    private static Object checkRange(Column column, long min, long max, String targetType)
            throws Exception {
        Long value = column.asLong();
        if (value == null) {
            return null;
        }
        if (value < min || value > max) {
            throw new ArithmeticException(String.format(
                    "值 %d 超出 %s 的取值范围[%d, %d]。", value, targetType, min, max));
        }
        return targetType.equals("tinyint") ? value.byteValue()
                : targetType.equals("smallint") ? (Object) value.shortValue()
                : value.intValue();
    }

    private interface FieldConverter {
        Object convert(Column column) throws Exception;
    }
}