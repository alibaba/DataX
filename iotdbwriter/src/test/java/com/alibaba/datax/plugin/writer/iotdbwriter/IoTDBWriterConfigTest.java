package com.alibaba.datax.plugin.writer.iotdbwriter;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.exception.DataXException;
import org.apache.tsfile.enums.ColumnCategory;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class IoTDBWriterConfigTest {

    @Test
    void treatsEmptyTreeColumnAsLegacyPlaceholder() {
        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.MODEL, "tree");
        parameters.put(Key.HOST, "127.0.0.1");
        parameters.put(Key.PORT, 6667);
        parameters.put(Key.USERNAME, "root");
        parameters.put(Key.PASSWORD, "root");
        parameters.put(Key.DEVICE, "root.factory.device");
        parameters.put(Key.MEASUREMENTS, Arrays.asList("temperature"));
        parameters.put(Key.COLUMN, java.util.Collections.emptyList());

        Configuration configuration = Configuration.from(parameters);
        IoTDBWriterConfig.validateAndSetDefaults(configuration);

        assertNull(IoTDBTreeWriterConfig.from(configuration));
        assertEquals(Arrays.asList("temperature"), configuration.getList(Key.MEASUREMENTS, String.class));
    }

    @Test
    void parsesTreeColumnSchemaAndType() {
        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.MODEL, "tree");
        parameters.put(Key.HOST, "127.0.0.1");
        parameters.put(Key.PORT, 6667);
        parameters.put(Key.USERNAME, "root");
        parameters.put(Key.PASSWORD, "root");
        parameters.put(Key.DEVICE, "root.factory.device");
        parameters.put(Key.COLUMN, Arrays.asList(column("temperature", "DOUBLE")));

        Configuration configuration = Configuration.from(parameters);
        IoTDBWriterConfig.validateAndSetDefaults(configuration);
        IoTDBTreeWriterConfig treeConfig = IoTDBTreeWriterConfig.from(configuration);

        assertEquals(Arrays.asList("temperature"), treeConfig.columnNames);
        assertEquals(Arrays.asList(org.apache.tsfile.enums.TSDataType.DOUBLE), treeConfig.columnTypes);
    }

    @Test
    void treatsTreeTimeColumnAsSpecialAndGivesItPrecedence() {
        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.MODEL, "tree");
        parameters.put(Key.HOST, "127.0.0.1");
        parameters.put(Key.PORT, 6667);
        parameters.put(Key.USERNAME, "root");
        parameters.put(Key.PASSWORD, "root");
        parameters.put(Key.DEVICE, "root.factory.device");
        parameters.put(Key.TIME_COLUMN_POSITION, 0);
        parameters.put(Key.COLUMN, Arrays.asList(
                column("temperature", "DOUBLE"),
                column("time", "TIMESTAMP"),
                column("humidity", "DOUBLE")));

        Configuration configuration = Configuration.from(parameters);
        IoTDBWriterConfig.validateAndSetDefaults(configuration);
        IoTDBTreeWriterConfig treeConfig = IoTDBTreeWriterConfig.from(configuration);

        assertEquals(1, configuration.getInt(Key.TIME_COLUMN_POSITION));
        assertEquals(1, treeConfig.timeColumnPosition);
        assertEquals(Arrays.asList("temperature", "humidity"), treeConfig.columnNames);
    }

    @Test
    void acceptsTableColumnCategoriesInTagAttributeFieldOrder() {
        Map<String, Object> parameters = tableParameters(Arrays.asList(
                tableColumn("site", "STRING", "TAG"),
                tableColumn("sensor", "STRING", "ATTRIBUTE"),
                tableColumn("reading", "DOUBLE", "FIELD")));

        Configuration configuration = Configuration.from(parameters);
        IoTDBWriterConfig.validateAndSetDefaults(configuration);
        IoTDBTableWriterConfig tableConfig = IoTDBTableWriterConfig.from(configuration);

        assertEquals(Arrays.asList(ColumnCategory.TAG, ColumnCategory.ATTRIBUTE, ColumnCategory.FIELD),
                tableConfig.columnCategories);
    }

    @Test
    void treatsTableTimeColumnAsSpecialAndExcludesItFromTabletSchema() {
        Configuration configuration = Configuration.from(tableParameters(Arrays.asList(
                tableColumn("site", "STRING", "TAG"),
                column("time", "TIMESTAMP"),
                tableColumn("reading", "DOUBLE", "FIELD"))));

        IoTDBWriterConfig.validateAndSetDefaults(configuration);
        IoTDBTableWriterConfig tableConfig = IoTDBTableWriterConfig.from(configuration);

        assertEquals(1, configuration.getInt(Key.TIME_COLUMN_POSITION));
        assertEquals(1, tableConfig.timeColumnPosition);
        assertEquals(Arrays.asList("site", "reading"), tableConfig.columnNames);
        assertEquals(Arrays.asList(ColumnCategory.TAG, ColumnCategory.FIELD), tableConfig.columnCategories);
    }

    @Test
    void acceptsTableColumnCategoriesInAnyOrder() {
        Configuration configuration = Configuration.from(tableParameters(Arrays.asList(
                tableColumn("reading", "DOUBLE", "FIELD"),
                tableColumn("sensor", "STRING", "ATTRIBUTE"),
                tableColumn("site", "STRING", "TAG"))));

        IoTDBWriterConfig.validateAndSetDefaults(configuration);
        IoTDBTableWriterConfig tableConfig = IoTDBTableWriterConfig.from(configuration);

        assertEquals(Arrays.asList(ColumnCategory.FIELD, ColumnCategory.ATTRIBUTE, ColumnCategory.TAG),
                tableConfig.columnCategories);
    }

    @Test
    void rejectsTreeWithoutColumnOrMeasurements() {
        Map<String, Object> parameters = treeParameters();
        parameters.remove(Key.MEASUREMENTS);

        assertThrows(DataXException.class,
                () -> IoTDBWriterConfig.validateAndSetDefaults(Configuration.from(parameters)));
    }

    @Test
    void rejectsTreeWithoutDevice() {
        Map<String, Object> parameters = treeParameters();
        parameters.remove(Key.DEVICE);

        assertThrows(DataXException.class,
                () -> IoTDBWriterConfig.validateAndSetDefaults(Configuration.from(parameters)));
    }

    private static Map<String, Object> treeParameters() {
        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.MODEL, "tree");
        parameters.put(Key.HOST, "127.0.0.1");
        parameters.put(Key.PORT, 6667);
        parameters.put(Key.USERNAME, "root");
        parameters.put(Key.PASSWORD, "root");
        parameters.put(Key.DEVICE, "root.factory.device");
        parameters.put(Key.MEASUREMENTS, Arrays.asList("temperature"));
        return parameters;
    }

    private static Map<String, Object> column(String name, String type) {
        Map<String, Object> column = new LinkedHashMap<String, Object>();
        column.put("name", name);
        column.put("type", type);
        return column;
    }

    private static Map<String, Object> tableParameters(java.util.List<Map<String, Object>> columns) {
        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.MODEL, "table");
        parameters.put(Key.HOST, "127.0.0.1");
        parameters.put(Key.PORT, 6667);
        parameters.put(Key.USERNAME, "root");
        parameters.put(Key.PASSWORD, "root");
        parameters.put(Key.TABLE, "readings");
        parameters.put(Key.COLUMN, columns);
        return parameters;
    }

    private static Map<String, Object> tableColumn(String name, String type, String category) {
        Map<String, Object> column = column(name, type);
        column.put("category", category);
        return column;
    }
}
