package com.alibaba.datax.plugin.writer.adbpgwriter.copy;

import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.element.ColumnCast;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Adb4pgClientProxy.convertValue 单元测试：不依赖数据库连接。
 *
 * <p>issue #2587：Oracle DATE（含时分秒）经 oraclereader 读出为 DATETIME，
 * asString() 带 " HH:mm:ss"；adb4pgclient SDK 的 convertDate 用
 * java.sql.Date.valueOf（只接受 yyyy-MM-dd），写 date 目标列抛
 * "Date transform error"。修复后 date/time 目标列在代理层按精度截断，
 * 日期时间族（date/time/timestamp）空串按 null 写入，非日期类型行为不变。
 *
 * <p>时区固定 GMT+8：与 DataX DateCast/StringCast 的默认 common.column.timeZone
 * 一致，保证 java.sql.Date/Time.toString()（JVM 默认时区）与字符串解析不产生日界漂移。
 */
public class Adb4pgClientProxyTest {

    private static TimeZone originalDefault;

    @BeforeAll
    static void pinTimeZone() {
        originalDefault = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("GMT+8"));
        // 运行时由 core 初始化；单测里绑定默认配置，启用字符串→日期解析
        ColumnCast.bind(Configuration.newDefault());
    }

    @AfterAll
    static void restoreTimeZone() {
        TimeZone.setDefault(originalDefault);
    }

    @Test
    @DisplayName("DATETIME（带时分秒）写 date 目标列：截断为 yyyy-MM-dd")
    void datetimeToDate() {
        DateColumn column = new DateColumn(Timestamp.valueOf("2026-12-08 10:30:45"));
        assertEquals("2026-12-08", Adb4pgClientProxy.convertValue(column, Types.DATE));
    }

    @Test
    @DisplayName("午夜 DATETIME 写 date 目标列：同样截断（reader 输出恒带时间部分）")
    void midnightDatetimeToDate() {
        DateColumn column = new DateColumn(Timestamp.valueOf("2026-12-08 00:00:00"));
        assertEquals("2026-12-08", Adb4pgClientProxy.convertValue(column, Types.DATE));
    }

    @Test
    @DisplayName("DATE 子类型写 date 目标列：日期不变")
    void dateSubTypeToDate() {
        DateColumn column = new DateColumn(java.sql.Date.valueOf("2026-12-08"));
        assertEquals("2026-12-08", Adb4pgClientProxy.convertValue(column, Types.DATE));
    }

    @Test
    @DisplayName("DATETIME 写 timestamp 目标列：保留完整 datetime 串（行为不变）")
    void datetimeToTimestamp() {
        DateColumn column = new DateColumn(Timestamp.valueOf("2026-12-08 10:30:45"));
        assertEquals("2026-12-08 10:30:45", Adb4pgClientProxy.convertValue(column, Types.TIMESTAMP));
    }

    @Test
    @DisplayName("DATETIME 写 time 目标列：截取 HH:mm:ss（原先 SDK Time.valueOf 同样会抛错）")
    void datetimeToTime() {
        DateColumn column = new DateColumn(Timestamp.valueOf("2026-12-08 10:30:45"));
        assertEquals("10:30:45", Adb4pgClientProxy.convertValue(column, Types.TIME));
    }

    @Test
    @DisplayName("TIME 子类型写 time 目标列：时间不变")
    void timeSubTypeToTime() {
        DateColumn column = new DateColumn(Time.valueOf("10:30:45"));
        assertEquals("10:30:45", Adb4pgClientProxy.convertValue(column, Types.TIME));
    }

    @Test
    @DisplayName("字符串 datetime 写 date 目标列：截断（transformer/varchar 来源）")
    void stringDatetimeToDate() {
        assertEquals("2026-12-08",
                Adb4pgClientProxy.convertValue(new StringColumn("2026-12-08 10:30:45"), Types.DATE));
    }

    @Test
    @DisplayName("字符串 date 写 date 目标列：原样通过（无日界漂移）")
    void stringDateToDate() {
        assertEquals("2026-12-08",
                Adb4pgClientProxy.convertValue(new StringColumn("2026-12-08"), Types.DATE));
    }

    @Test
    @DisplayName("空串按 null 写入（date/time/timestamp 列，空串不是合法时间值）")
    void emptyStringToNull() {
        assertNull(Adb4pgClientProxy.convertValue(new StringColumn(""), Types.DATE));
        assertNull(Adb4pgClientProxy.convertValue(new StringColumn(""), Types.TIME));
        assertNull(Adb4pgClientProxy.convertValue(new StringColumn(""), Types.TIMESTAMP));
    }

    @Test
    @DisplayName("null 列 / null 值返回 null")
    void nullValues() {
        assertNull(Adb4pgClientProxy.convertValue(null, Types.DATE));
        assertNull(Adb4pgClientProxy.convertValue(new DateColumn(), Types.DATE));
        assertNull(Adb4pgClientProxy.convertValue(new StringColumn((String) null), Types.DATE));
    }

    @Test
    @DisplayName("非日期类型仍走 rawData（行为不变）")
    void rawDataForNonDateTypes() {
        assertEquals(BigInteger.valueOf(42), Adb4pgClientProxy.convertValue(new LongColumn(42), Types.INTEGER));
        assertEquals("abc", Adb4pgClientProxy.convertValue(new StringColumn("abc"), Types.VARCHAR));
    }

    @Test
    @DisplayName("未匹配表列的缺省 TIMESTAMP 语义：走 asString()（行为不变）")
    void unmatchedColumnFallsBackToString() {
        assertEquals("abc", Adb4pgClientProxy.convertValue(new StringColumn("abc"), Types.TIMESTAMP));
    }
}