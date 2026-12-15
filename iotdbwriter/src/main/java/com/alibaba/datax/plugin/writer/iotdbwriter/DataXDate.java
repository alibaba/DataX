package com.alibaba.datax.plugin.writer.iotdbwriter;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.Date;

/**
 * DataX 的 DATE 列以 epoch millis 表示。IoTDB 的 DATE 列在 session 层只接受
 * {@link LocalDate}（下发 {@link Date} 会抛 ClassCastException），这里统一按
 * JVM 默认时区把毫秒折算成日期，保证 Tree 和 Table 两条写入路径结果一致。
 */
final class DataXDate {
    private DataXDate() {
    }

    static LocalDate toLocalDate(Long epochMillis) {
        if (epochMillis == null) {
            return null;
        }
        return Instant.ofEpochMilli(epochMillis).atZone(ZoneId.systemDefault()).toLocalDate();
    }

    static LocalDate toLocalDate(Date date) {
        return date == null ? null : toLocalDate(date.getTime());
    }
}
