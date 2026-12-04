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
            } catch (DataXException e) {
                throw e;
            } catch (Exception e) {
                throw DataXException.asDataXException(PAIMON_WRITE_ERROR,
                        String.format("第 %s 列(name=%s, targetType=%s)转换失败：%s",
                                i, rowType.getFieldNames().get(i), rowType.getTypeAt(i), e.getMessage()), e);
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
            return column -> column.asLong().byteValue();
        }
        if (type instanceof SmallIntType) {
            return column -> column.asLong().shortValue();
        }
        if (type instanceof IntType) {
            return column -> column.asLong().intValue();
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
            return column -> BinaryString.fromString(column.asString());
        }
        if (type instanceof DecimalType) {
            DecimalType decimalType = (DecimalType) type;
            return column -> {
                BigDecimal decimal = column.asBigDecimal();
                return decimal == null ? null
                        : Decimal.fromBigDecimal(decimal, decimalType.getPrecision(), decimalType.getScale());
            };
        }
        if (type instanceof DateType) {
            // Paimon 的 DATE 是 epoch day（int）
            return column -> DateTimeUtils.toInternal(new Date(column.asDate().getTime()).toLocalDate());
        }
        if (type instanceof TimeType) {
            return column -> DateTimeUtils.toInternal(LocalTime.parse(column.asString()));
        }
        if (type instanceof TimestampType || type instanceof LocalZonedTimestampType) {
            return column -> Timestamp.fromEpochMillis(column.asDate().getTime());
        }
        if (type instanceof BinaryType || type instanceof VarBinaryType) {
            return Column::asBytes;
        }
        throw DataXException.asDataXException(PAIMON_TYPE_ERROR,
                String.format("列 [%s] 的类型 [%s] 暂不支持写入。", fieldName, type));
    }

    private interface FieldConverter {
        Object convert(Column column) throws Exception;
    }
}