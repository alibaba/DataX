package com.alibaba.datax.plugin.writer.hdfswriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.exception.DataXException;
import org.apache.hadoop.hive.common.type.HiveDecimal;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Locale;

/**
 * DECIMAL 列的解析与取值。
 *
 * <p>这里刻意不复用 {@code Column#asDouble()}：{@code Double} 只有 15~16 位有效数字，
 * Hive 的 DECIMAL 精度上限是 38 位，任何经过 double 的路径都会丢精度
 * （例如 {@code 99999999999999.99} 会变成 {@code 99999999999999.98}）。
 * {@code DoubleColumn} 内部保存的是原始字符串，因此 {@code asBigDecimal()} 是无损的。
 */
final class DecimalTypeSupport {

    /** Hive 支持的最大精度。 */
    static final int MAX_PRECISION = 38;

    private static final String TYPE_NAME = "decimal";

    private DecimalTypeSupport() {
    }

    /**
     * 判断配置里的列类型是否为 DECIMAL。
     * 需要兼容 {@code DECIMAL}、{@code decimal(17,2)}、{@code DECIMAL(20, 4)}。
     */
    static boolean isDecimalType(String type) {
        return type != null && type.trim().toLowerCase(Locale.ROOT).startsWith(TYPE_NAME);
    }

    /**
     * 解析配置里的 DECIMAL 精度和标度。
     *
     * @param type       配置的列类型，例如 {@code decimal(17,2)}
     * @param columnName 仅用于报错信息
     */
    static DecimalInfo parseDecimalInfo(String type, String columnName) {
        String normalized = type.trim().toLowerCase(Locale.ROOT);
        int left = normalized.indexOf('(');
        int right = normalized.indexOf(')');
        if (left < 0 || right < left) {
            throw DataXException.asDataXException(HdfsWriterErrorCode.ILLEGAL_VALUE,
                    String.format("列[%s]的类型[%s]缺少精度声明，请配置为 DECIMAL(precision,scale)，例如 DECIMAL(17,2)。",
                            columnName, type));
        }
        String[] parts = normalized.substring(left + 1, right).split(",");
        if (parts.length != 2) {
            throw DataXException.asDataXException(HdfsWriterErrorCode.ILLEGAL_VALUE,
                    String.format("列[%s]的类型[%s]格式不合法，请配置为 DECIMAL(precision,scale)，例如 DECIMAL(17,2)。",
                            columnName, type));
        }
        int precision;
        int scale;
        try {
            precision = Integer.parseInt(parts[0].trim());
            scale = Integer.parseInt(parts[1].trim());
        } catch (NumberFormatException e) {
            throw DataXException.asDataXException(HdfsWriterErrorCode.ILLEGAL_VALUE,
                    String.format("列[%s]的类型[%s]格式不合法，请配置为 DECIMAL(precision,scale)，例如 DECIMAL(17,2)。",
                            columnName, type));
        }
        if (precision < 1 || precision > MAX_PRECISION) {
            throw DataXException.asDataXException(HdfsWriterErrorCode.ILLEGAL_VALUE,
                    String.format("列[%s]的 DECIMAL 精度[%d]超出范围，Hive 要求 precision 在 1~%d 之间。",
                            columnName, precision, MAX_PRECISION));
        }
        if (scale < 0 || scale > precision) {
            throw DataXException.asDataXException(HdfsWriterErrorCode.ILLEGAL_VALUE,
                    String.format("列[%s]的 DECIMAL 标度[%d]超出范围，要求 0 <= scale <= precision(%d)。",
                            columnName, scale, precision));
        }
        return new DecimalInfo(precision, scale);
    }

    /**
     * 把 DataX 列无损转成 HiveDecimal，并按目标精度校验。
     *
     * <p>校验是必须的：ORC 写入超出精度范围的值不会抛异常，而是**静默写成 null**。
     * 与其让用户拿到一份缺列的数据，不如在这里按脏数据拒绝。
     *
     * @param value DataX 的列，可能为 null
     * @param info  目标 DECIMAL 精度
     * @return 无损转换后的 HiveDecimal；入参为 null 时返回 null
     */
    static HiveDecimal toHiveDecimal(Column value, DecimalInfo info) {
        BigDecimal decimal = value.asBigDecimal();
        if (decimal == null) {
            return null;
        }
        // 只做标度裁剪（四舍五入），整数位不做任何截断
        BigDecimal scaled = decimal.setScale(info.getScale(), RoundingMode.HALF_UP);
        if (scaled.precision() - scaled.scale() > info.getPrecision() - info.getScale()) {
            throw new IllegalArgumentException(String.format(
                    "数值[%s]超出目标类型 DECIMAL(%d,%d) 的可表示范围，整数位最多 %d 位。",
                    decimal.toPlainString(), info.getPrecision(), info.getScale(),
                    info.getPrecision() - info.getScale()));
        }
        HiveDecimal hiveDecimal = HiveDecimal.create(scaled);
        if (hiveDecimal == null) {
            throw new IllegalArgumentException(String.format(
                    "数值[%s]转换为 HiveDecimal 失败，目标类型 DECIMAL(%d,%d)。",
                    decimal.toPlainString(), info.getPrecision(), info.getScale()));
        }
        return hiveDecimal;
    }

    /** DECIMAL 精度信息。 */
    static final class DecimalInfo {
        private final int precision;
        private final int scale;

        DecimalInfo(int precision, int scale) {
            this.precision = precision;
            this.scale = scale;
        }

        int getPrecision() {
            return precision;
        }

        int getScale() {
            return scale;
        }
    }
}
