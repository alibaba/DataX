package com.alibaba.datax.plugin.writer.paimonwriter;

import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.testdoubles.TestRecords;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.junit.jupiter.api.Test;

import java.text.SimpleDateFormat;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 不需要容器的转换单测：覆盖 PaimonRowConverter 的边界语义，
 * 主要是会被静默写错的类型（时间时区、decimal 精度、int 截断）。
 */
public class PaimonRowConverterTest {

    @Test
    public void testTimestampUsesWallClockNotUtc() throws Exception {
        // timestamp 无时区：写进去的是什么点，读回来就该是那个点。
        // 之前用 fromEpochMillis 会按 UTC 解释，Asia/Shanghai 下整体偏移 8 小时。
        String text = "2024-03-01 10:00:00";
        java.util.Date input = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(text);

        PaimonRowConverter converter = PaimonRowConverter.create(
                RowType.of(DataTypes.TIMESTAMP()));
        Record record = TestRecords.record();
        record.addColumn(new DateColumn(input));
        GenericRow row = converter.convert(record);

        org.apache.paimon.data.Timestamp ts =
                (org.apache.paimon.data.Timestamp) row.getField(0);
        LocalDateTime result = ts.toLocalDateTime();
        assertEquals(LocalDateTime.of(2024, 3, 1, 10, 0, 0), result,
                "TIMESTAMP 写入必须按墙钟写入；如果得到 "
                        + result + " 说明被按 UTC 错误解释了（本地时区 "
                        + TimeZone.getDefault().getID() + "）");
    }

    @Test
    public void testDateColumn() throws Exception {
        java.util.Date input = new SimpleDateFormat("yyyy-MM-dd").parse("2024-03-01");
        PaimonRowConverter converter = PaimonRowConverter.create(
                RowType.of(DataTypes.DATE()));
        Record record = TestRecords.record();
        record.addColumn(new DateColumn(input));
        GenericRow row = converter.convert(record);

        int epochDay = (int) row.getField(0);
        assertEquals(LocalDate.of(2024, 3, 1).toEpochDay(), epochDay);
    }

    @Test
    public void testDecimalOverflowRejected() throws Exception {
        // Paimon 的 Decimal.fromBigDecimal 在精度超限时返回 null，
        // 不能让整列静默变 NULL，必须报错。
        PaimonRowConverter converter = PaimonRowConverter.create(
                RowType.of(DataTypes.DECIMAL(10, 2)));
        Record record = TestRecords.record();
        record.addColumn(new StringColumn("12345678901.23")); // precision 13 > 10
        DataXException e = assertThrows(DataXException.class,
                () -> converter.convert(record));
        assertTrue(e.getMessage().contains("超出列精度"));
    }

    @Test
    public void testDecimalNormalRounds() throws Exception {
        PaimonRowConverter converter = PaimonRowConverter.create(
                RowType.of(DataTypes.DECIMAL(10, 2)));
        Record record = TestRecords.record();
        record.addColumn(new StringColumn("123.456"));
        GenericRow row = converter.convert(record);
        assertEquals("123.46", row.getField(0).toString());
    }

    @Test
    public void testIntOverflowRejected() throws Exception {
        PaimonRowConverter converter = PaimonRowConverter.create(
                RowType.of(new IntType()));
        Record record = TestRecords.record();
        record.addColumn(new LongColumn(123456789012L)); // > Integer.MAX_VALUE
        assertThrows(DataXException.class, () -> converter.convert(record));
    }

    @Test
    public void testVarcharLengthRejected() throws Exception {
        PaimonRowConverter converter = PaimonRowConverter.create(
                RowType.of(DataTypes.VARCHAR(3)));
        Record record = TestRecords.record();
        record.addColumn(new StringColumn("abcdefgh"));
        assertThrows(DataXException.class, () -> converter.convert(record));
    }

    @Test
    public void testColumnNumberMismatchRejected() throws Exception {
        PaimonRowConverter converter = PaimonRowConverter.create(
                RowType.of(DataTypes.INT(), DataTypes.STRING()));
        Record record = TestRecords.record();
        record.addColumn(new LongColumn(1));
        assertThrows(DataXException.class, () -> converter.convert(record));
    }

    @Test
    public void testColumnContextInErrorMessage() throws Exception {
        // DoubleColumn 写 TIMESTAMP 列：asDate() 会失败，错误信息必须带上列号和目标类型
        PaimonRowConverter converter = PaimonRowConverter.create(
                RowType.of(DataTypes.TIMESTAMP()));
        Record record = TestRecords.record();
        record.addColumn(new DoubleColumn(3.5));
        DataXException e = assertThrows(DataXException.class,
                () -> converter.convert(record));
        assertTrue(e.getMessage().contains("第 0 列"),
                "错误信息应该带列号便于定位：" + e.getMessage());
        assertTrue(e.getMessage().contains("timestamp") || e.getMessage().contains("TIMESTAMP"),
                "错误信息应该带目标类型：" + e.getMessage());
    }
}
