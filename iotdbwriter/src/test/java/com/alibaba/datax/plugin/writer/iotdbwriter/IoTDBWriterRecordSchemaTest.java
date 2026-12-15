package com.alibaba.datax.plugin.writer.iotdbwriter;

import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.testdoubles.TestRecords;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IoTDBWriterRecordSchemaTest {

    @Test
    void resolvesInputValuesByNameWhenReaderAndWriterOrderDiffer() {
        Record record = TestRecords.row(
                new DateColumn(1234L), new DoubleColumn(21.5d), new StringColumn("north"));
        record.setMeta(Collections.singletonMap("datax.iotdb.schema.columnNames.v1",
                IoTDBWriterRecordSchema.encode(Arrays.asList("time", "reading", "site"))));

        IoTDBWriterRecordSchema.Contract contract = new IoTDBWriterRecordSchema.Contract(
                Arrays.asList("site", "reading"), 1);
        IoTDBWriterRecordSchema.Mapping mapping = contract.resolve(record);

        assertEquals(0, mapping.timeColumnIndex);
        assertEquals(2, mapping.valueColumnIndexes[0]);
        assertEquals(1, mapping.valueColumnIndexes[1]);
    }

    @Test
    void failsClearlyWhenSourceAndWriterColumnNamesDiffer() {
        Record record = TestRecords.row(
                new DateColumn(1234L), new DoubleColumn(21.5d), new DoubleColumn(40.0d));
        record.setMeta(Collections.singletonMap(IoTDBWriterRecordSchema.COLUMN_NAMES_META_KEY,
                IoTDBWriterRecordSchema.encode(Arrays.asList("time", "temperature", "humidity"))));

        DataXException error = assertThrows(DataXException.class,
                () -> new IoTDBWriterRecordSchema.Contract(Arrays.asList("site", "reading"), 0)
                        .resolve(record));

        assertTrue(error.getMessage().contains("Input column names do not match"));
        assertTrue(error.getMessage().contains("Missing columns"));
        assertTrue(error.getMessage().contains("Unexpected columns"));
    }

    @Test
    void fallsBackToConfiguredPositionsWhenReaderHasNoSchemaMetadata() {
        Record record = TestRecords.row(
                new StringColumn("north"), new DateColumn(1234L), new DoubleColumn(21.5d));
        IoTDBWriterRecordSchema.Mapping mapping = new IoTDBWriterRecordSchema.Contract(
                Arrays.asList("site", "reading"), 1).resolve(record);

        assertEquals(1, mapping.timeColumnIndex);
        assertEquals(0, mapping.valueColumnIndexes[0]);
        assertEquals(2, mapping.valueColumnIndexes[1]);
    }

    @Test
    void rejectsTimeColumnPositionOutsideTheInputRecord() {
        // timeColumnPosition=3 但输入只有 3 列（含潜在的时间列），越界后 getColumn 会返回 null，
        // 不能让它退化成“时间列为空”的脏数据。
        Record withoutMetadata = TestRecords.row(
                new StringColumn("north"), new DateColumn(1234L), new DoubleColumn(21.5d));
        DataXException error = assertThrows(DataXException.class,
                () -> new IoTDBWriterRecordSchema.Contract(Arrays.asList("site", "reading"), 3)
                        .resolve(withoutMetadata));
        assertTrue(error.getMessage().contains("timeColumnPosition 3"));

        // 读数带了列名 metadata 时按名字定位时间列，配置里的越界位置不影响映射，不应报错。
        Record withMetadata = TestRecords.row(
                new StringColumn("north"), new DateColumn(1234L), new DoubleColumn(21.5d));
        withMetadata.setMeta(Collections.singletonMap(IoTDBWriterRecordSchema.COLUMN_NAMES_META_KEY,
                IoTDBWriterRecordSchema.encode(Arrays.asList("site", "time", "reading"))));
        IoTDBWriterRecordSchema.Mapping mapping = new IoTDBWriterRecordSchema.Contract(
                Arrays.asList("site", "reading"), 3).resolve(withMetadata);
        assertEquals(1, mapping.timeColumnIndex);
        assertEquals(0, mapping.valueColumnIndexes[0]);
        assertEquals(2, mapping.valueColumnIndexes[1]);
    }
}
