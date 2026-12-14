package com.alibaba.datax.plugin.reader.iotdbreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.testdoubles.TestRecords;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.Field;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.utils.Binary;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class IoTDBReaderRecordMapperTest {

    @Test
    void exposesOutputColumnNamesIncludingInsertedTimeColumn() {
        assertEquals(Arrays.asList("temperature", "time", "humidity"),
                IoTDBReaderRecordMapper.outputColumnNames(
                        Arrays.asList("time", "temperature", "humidity"), 2, 1));
    }

    @Test
    void exposesOutputColumnNamesWhenTimeIsAQueryField() {
        assertEquals(Arrays.asList("temperature", "time", "humidity"),
                IoTDBReaderRecordMapper.outputColumnNames(
                        Arrays.asList("temperature", "time", "humidity"), 3, 1));
    }

    @Test
    void attachesColumnNamesAsRecordMetadata() {
        Map<String, String> metadata = IoTDBReaderRecordMapper.columnNamesMetadata(
                Arrays.asList("time", "temperature"));

        assertEquals("v1|dGltZQ,dGVtcGVyYXR1cmU",
                metadata.get(IoTDBReaderRecordMapper.COLUMN_NAMES_META_KEY));
        assertEquals(Collections.singleton("datax.iotdb.schema.columnNames.v1"), metadata.keySet());
    }

    @Test
    void mapsTableRowWhenSessionFieldsDoNotContainTime() {
        RowRecord row = new RowRecord(900L);
        row.addField(stringField("north"));
        row.addField(21.5d, TSDataType.DOUBLE);
        Record record = TestRecords.record();

        IoTDBReaderRecordMapper.append(row, record,
                Arrays.asList("time", "site", "reading"),
                Arrays.asList("INT64", "STRING", "DOUBLE"), 0);

        assertEquals(3, record.getColumnNumber());
        assertEquals(900L, record.getColumn(0).asLong().longValue());
        assertEquals("north", record.getColumn(1).asString());
        assertEquals(21.5d, record.getColumn(2).asDouble(), 0.000001d);
    }

    @Test
    void mapsTreeRowWhenSessionFieldsContainTimeAndTimeIsInTheMiddle() {
        RowRecord row = new RowRecord(900L);
        row.addField(1234L, TSDataType.INT64);
        row.addField(stringField("north"));
        row.addField(21.5d, TSDataType.DOUBLE);
        Record record = TestRecords.record();

        IoTDBReaderRecordMapper.append(row, record,
                Arrays.asList("time", "site", "reading"),
                Arrays.asList("INT64", "STRING", "DOUBLE"), 1);

        assertEquals(3, record.getColumnNumber());
        assertEquals("north", record.getColumn(0).asString());
        assertEquals(1234L, record.getColumn(1).asLong().longValue());
        assertEquals(21.5d, record.getColumn(2).asDouble(), 0.000001d);
    }

    @Test
    void preservesDeclaredTypeForNullField() {
        RowRecord row = new RowRecord(900L);
        row.addField(null, TSDataType.DOUBLE);
        Record record = TestRecords.record();

        IoTDBReaderRecordMapper.append(row, record, Arrays.asList("Time", "reading"),
                Arrays.asList("INT64", "DOUBLE"), 0);

        assertEquals(2, record.getColumnNumber());
        assertEquals(900L, record.getColumn(0).asLong().longValue());
        assertEquals(Column.Type.DOUBLE, record.getColumn(1).getType());
        assertNull(record.getColumn(1).getRawData());
    }

    @Test
    void doesNotInjectTimeWhenResultHasNoTimeColumn() {
        RowRecord row = new RowRecord(0L);
        row.addField(42L, TSDataType.INT64);
        Record record = TestRecords.record();
        java.util.List<String> names = Collections.singletonList("count(root.sg.d1.s1)");

        IoTDBReaderRecordMapper.append(row, record, names, Collections.singletonList("INT64"), 0);

        assertEquals(1, record.getColumnNumber(), "聚合结果没有 time 列，不应补一个行时间");
        assertEquals(42L, record.getColumn(0).asLong().longValue());
        assertEquals(names, IoTDBReaderRecordMapper.outputColumnNames(names, 1, 0));
    }

    @Test
    void stripsConfiguredDevicePrefix() {
        assertEquals(Arrays.asList("time", "s1", "s2"), IoTDBReaderRecordMapper.stripTreeDevicePrefix(
                Arrays.asList("time", "root.sg.d1.s1", "root.sg.d1.s2"), "root.sg.d1"));
    }

    @Test
    void stripsCommonDevicePathWhenDeviceIsNotConfigured() {
        assertEquals(Arrays.asList("s1", "time", "`a.b`"), IoTDBReaderRecordMapper.stripTreeDevicePrefix(
                Arrays.asList("root.sg.d1.s1", "time", "root.sg.d1.`a.b`"), null));
    }

    @Test
    void keepsFullPathsAcrossDevicesAndForExpressions() {
        java.util.List<String> multiDevice = Arrays.asList("time", "root.sg.d1.s1", "root.sg.d2.s1");
        assertEquals(multiDevice, IoTDBReaderRecordMapper.stripTreeDevicePrefix(multiDevice, null));
        java.util.List<String> aggregate = Collections.singletonList("count(root.sg.d1.s1)");
        assertEquals(aggregate, IoTDBReaderRecordMapper.stripTreeDevicePrefix(aggregate, null));
    }

    private static Field stringField(String value) {
        Field field = new Field(TSDataType.STRING);
        field.setBinaryV(new Binary(value, StandardCharsets.UTF_8));
        return field;
    }
}
