package com.alibaba.datax.plugin.writer.iotdbwriter;

import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.write.record.Tablet;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class IoTDBTableWriterRecordMapperTest {

    /** 按配置构造 Tablet 追加一行，与 IoTDBWriter.Task.flushTable 使用同一条代码路径。 */
    private static void appendRecord(Record record, Tablet tablet, IoTDBTableWriterConfig config,
                                     int rowIndex) {
        IoTDBTableWriterRecordMapper.append(record, tablet, config, rowIndex,
                new IoTDBWriterRecordSchema.Contract(config.columnNames, config.timeColumnPosition)
                        .resolve(record));
    }

    @Test
    void createsTabletWithCategoriesAndConvertsNonFirstTimeColumn() {
        IoTDBTableWriterConfig config = tableConfig();
        Tablet tablet = IoTDBTableWriterRecordMapper.newTablet(config, 2);
        Record record = TestRecords.row(
                new StringColumn("north"),
                new DateColumn(1234L),
                new DoubleColumn(21.5d));

        appendRecord(record, tablet, config, 0);
        tablet.setRowSize(1);

        assertEquals(1, tablet.getRowSize());
        assertEquals(1234L, tablet.getTimestamps()[0]);
        assertEquals(ColumnCategory.TAG, tablet.getColumnTypes().get(0));
        assertEquals(ColumnCategory.FIELD, tablet.getColumnTypes().get(1));
        assertEquals("north", ((org.apache.tsfile.utils.Binary[]) tablet.getValues()[0])[0]
                .getStringValue(StandardCharsets.UTF_8));
        assertEquals(21.5d, ((double[]) tablet.getValues()[1])[0], 0.000001d);
    }

    @Test
    void mapsTabletValuesByColumnNameWhenInputOrderDiffers() {
        IoTDBTableWriterConfig config = tableConfig();
        Tablet tablet = IoTDBTableWriterRecordMapper.newTablet(config, 1);
        Record record = TestRecords.row(
                new DateColumn(1234L),
                new DoubleColumn(21.5d),
                new StringColumn("north"));
        record.setMeta(Collections.singletonMap(IoTDBWriterRecordSchema.COLUMN_NAMES_META_KEY,
                IoTDBWriterRecordSchema.encode(Arrays.asList("time", "reading", "site"))));

        appendRecord(record, tablet, config, 0);
        tablet.setRowSize(1);

        assertEquals(1234L, tablet.getTimestamps()[0]);
        assertEquals("north", ((org.apache.tsfile.utils.Binary[]) tablet.getValues()[0])[0]
                .getStringValue(StandardCharsets.UTF_8));
        assertEquals(21.5d, ((double[]) tablet.getValues()[1])[0], 0.000001d);
    }

    @Test
    void rejectsRecordWidthBeforeMutatingTablet() {
        IoTDBTableWriterConfig config = tableConfig();
        Tablet tablet = IoTDBTableWriterRecordMapper.newTablet(config, 2);
        Record record = TestRecords.row(new DateColumn(1234L), new DoubleColumn(21.5d));

        assertThrows(IllegalArgumentException.class, () -> appendRecord(record, tablet, config, 0));
        assertEquals(0, tablet.getRowSize());
    }

    @Test
    void conversionFailureLeavesTabletRowAvailableForNextRecord() {
        IoTDBTableWriterConfig config = tableConfig();
        Tablet tablet = IoTDBTableWriterRecordMapper.newTablet(config, 2);
        Record invalidRecord = TestRecords.row(
                new StringColumn("north"),
                new DateColumn(1234L),
                new StringColumn("not-a-number"));

        assertThrows(DataXException.class, () -> appendRecord(invalidRecord, tablet, config, 0));
        assertEquals(0, tablet.getRowSize());

        Record validRecord = TestRecords.row(
                new StringColumn("north"),
                new DateColumn(5678L),
                new DoubleColumn(21.5d));
        appendRecord(validRecord, tablet, config, 0);
        tablet.setRowSize(1);

        assertEquals(1, tablet.getRowSize());
        assertEquals(5678L, tablet.getTimestamps()[0]);
        assertEquals(21.5d, ((double[]) tablet.getValues()[1])[0], 0.000001d);
    }

    @Test
    void convertsDateUsingTheDefaultTimeZone() {
        // DataX 的 DATE 是 epoch millis，按 JVM 默认时区折算日期；固定时区避免依赖运行机器。
        TimeZone previous = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
        try {
            // 2024-03-01T00:00:00+08:00 = 1709222400000
            assertEquals(java.time.LocalDate.of(2024, 3, 1), IoTDBTableWriterRecordMapper.convert(
                    new DateColumn(1709222400000L), TSDataType.DATE));
            // 同一毫秒经 tree 路径的辅助类也必须得到同一天
            assertEquals(java.time.LocalDate.of(2024, 3, 1),
                    DataXDate.toLocalDate(1709222400000L));

            // 走完整的 Tablet 构造路径（Table 模型），确认 DATE 落在 Tablet 的值上。
            // column 中 time 已占位，因此 timeColumnPosition 取 0 即可。
            IoTDBTableWriterConfig config = dateTableConfig();
            Tablet tablet = IoTDBTableWriterRecordMapper.newTablet(config, 1);
            Record record = TestRecords.row(new DateColumn(6800L), new StringColumn("north"),
                    new DateColumn(1709222400000L));
            record.setMeta(Collections.singletonMap(IoTDBWriterRecordSchema.COLUMN_NAMES_META_KEY,
                    IoTDBWriterRecordSchema.encode(Arrays.asList("time", "site", "day"))));
            appendRecord(record, tablet, config, 0);
            tablet.setRowSize(1);
            // Tablet 的列不含 time，site 为第 0 列，day 为第 1 列
            assertEquals(java.time.LocalDate.of(2024, 3, 1),
                    ((java.time.LocalDate[]) tablet.getValues()[1])[0]);
        } finally {
            TimeZone.setDefault(previous);
        }
    }

    private static IoTDBTableWriterConfig dateTableConfig() {
        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.MODEL, "table");
        parameters.put(Key.HOST, "127.0.0.1");
        parameters.put(Key.PORT, 6667);
        parameters.put(Key.USERNAME, "root");
        parameters.put(Key.PASSWORD, "root");
        parameters.put(Key.TABLE, "date_readings");
        parameters.put(Key.COLUMN, Arrays.asList(
                column("time", "TIMESTAMP", null),
                column("site", "STRING", "TAG"),
                column("day", "DATE", "FIELD")));
        Configuration configuration = Configuration.from(parameters);
        IoTDBWriterConfig.validateAndSetDefaults(configuration);
        return IoTDBTableWriterConfig.from(configuration);
    }

    private static IoTDBTableWriterConfig tableConfig() {
        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.MODEL, "table");
        parameters.put(Key.HOST, "127.0.0.1");
        parameters.put(Key.PORT, 6667);
        parameters.put(Key.USERNAME, "root");
        parameters.put(Key.PASSWORD, "root");
        parameters.put(Key.TABLE, "readings");
        parameters.put(Key.TIME_COLUMN_POSITION, 1);
        parameters.put(Key.COLUMN, Arrays.asList(
                column("site", "STRING", "TAG"),
                column("reading", "DOUBLE", "FIELD")));
        Configuration configuration = Configuration.from(parameters);
        IoTDBWriterConfig.validateAndSetDefaults(configuration);
        return IoTDBTableWriterConfig.from(configuration);
    }

    private static Map<String, Object> column(String name, String type, String category) {
        Map<String, Object> column = new LinkedHashMap<String, Object>();
        column.put("name", name);
        column.put("type", type);
        if (category != null) {
            column.put("category", category);
        }
        return column;
    }
}
