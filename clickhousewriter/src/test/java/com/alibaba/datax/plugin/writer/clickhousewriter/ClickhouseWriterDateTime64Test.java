package com.alibaba.datax.plugin.writer.clickhousewriter;

import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.StringColumn;
import org.junit.jupiter.api.Test;
import ru.yandex.clickhouse.response.ClickHouseColumnInfo;

import java.sql.Timestamp;
import java.sql.Types;

import static com.alibaba.datax.plugin.writer.clickhousewriter.ClickhouseWriter.Task.formatOtherValue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class ClickhouseWriterDateTime64Test {
    @Test
    void usesTheScaleReportedByTheBundledDriver() {
        ClickHouseColumnInfo info = ClickHouseColumnInfo.parse(
                "Nullable(DateTime64(6, 'Asia/Shanghai'))", "created_at");
        assertEquals(Types.OTHER, info.getClickHouseDataType().getSqlType());

        Timestamp timestamp = new Timestamp(1704067200000L);
        timestamp.setNanos(123456789);
        DateColumn column = new DateColumn(timestamp);
        String seconds = column.asString();
        assertEquals(seconds + ".123", formatOtherValue("DateTime64(3)", column));
        assertEquals(seconds + ".123456", formatOtherValue(info.getCleanTypeName(), column));
        assertEquals(seconds + ".123456789", formatOtherValue("DateTime64(9)", column));
        assertEquals(seconds, formatOtherValue("DateTime64(0)", column));
    }

    @Test
    void preservesLeadingZeroesForMillisecondValuesOnBothSidesOfTheEpoch() {
        DateColumn after = new DateColumn(4L);
        DateColumn before = new DateColumn(-996L);
        assertEquals(after.asString() + ".004000", formatOtherValue("DateTime64(6)", after));
        assertEquals(before.asString() + ".004", formatOtherValue("DateTime64(3)", before));
    }

    @Test
    void preservesSubMillisecondDigitsAndDoesNotAppendASecondFraction() {
        Timestamp timestamp = new Timestamp(1704067200000L);
        timestamp.setNanos(1234);
        DateColumn column = new DateColumn(timestamp);
        assertEquals(column.asString() + ".000001", formatOtherValue("DateTime64(6)", column));

        DateColumn formatted = new DateColumn(123L) {
            @Override
            public String asString() {
                return "1970-01-01 08:00:00.123";
            }
        };
        assertEquals(formatted.asString(), formatOtherValue("DateTime64(3)", formatted));
    }

    @Test
    void leavesNullStringsAndUnrelatedTypesAlone() {
        assertNull(formatOtherValue("DateTime64(3)", new DateColumn()));
        StringColumn text = new StringColumn("2024-01-01 08:00:00.456");
        assertEquals(text.asString(), formatOtherValue("DateTime64(3)", text));
        DateColumn column = new DateColumn(4L);
        assertEquals(column.asString(), formatOtherValue("DateTime", column));
        assertEquals(column.asString(), formatOtherValue("Other", column));
    }
}
