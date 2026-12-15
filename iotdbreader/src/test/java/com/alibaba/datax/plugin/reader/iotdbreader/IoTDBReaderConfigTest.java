package com.alibaba.datax.plugin.reader.iotdbreader;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class IoTDBReaderConfigTest {

    @Test
    void derivesTimePositionWhenLegacyMeasurementsContainsTime() {
        Configuration config = Configuration.from(baseParameters());
        config.set(Key.DEVICE, "root.factory.device");
        config.set(Key.MEASUREMENTS, Arrays.asList("site", "time", "reading"));

        IoTDBReaderConfig.validateAndSetDefaults(config);
        List<String> queries = IoTDBReaderConfig.queries(config);

        assertEquals(1, queries.size());
        assertEquals(1, config.getInt(Key.TIME_COLUMN_POSITION));
        assertEquals("SELECT site,reading FROM root.factory.device", queries.get(0));
    }

    @Test
    void treeColumnProjectionIgnoresTimeMeasurementInGeneratedSql() {
        Configuration config = Configuration.from(baseParameters());
        config.set(Key.DEVICE, "root.factory.device");
        config.set(Key.COLUMN, Arrays.asList("reading", "time", "site"));

        IoTDBReaderConfig.validateAndSetDefaults(config);
        List<String> queries = IoTDBReaderConfig.queries(config);

        assertEquals("SELECT reading,site FROM root.factory.device", queries.get(0));
        assertEquals(1, config.getInt(Key.TIME_COLUMN_POSITION));
    }

    @Test
    void rejectsWildcardCombinedWithExplicitTimeColumn() {
        Configuration config = Configuration.from(baseParameters());
        config.set(Key.DEVICE, "root.factory.device");
        config.set(Key.COLUMN, Arrays.asList("*", "time"));

        assertThrows(DataXException.class, () -> IoTDBReaderConfig.validateAndSetDefaults(config));
    }

    @Test
    void tableColumnGeneratesQueryAndPlacesTime() {
        Configuration config = Configuration.from(baseParameters());
        config.set(Key.MODEL, "table");
        config.set(Key.TABLE, "readings");
        config.set(Key.COLUMN, Arrays.asList("site", "time", "reading"));
        config.set(Key.WHERE, "site = 'north'");

        IoTDBReaderConfig.validateAndSetDefaults(config);
        List<String> queries = IoTDBReaderConfig.queries(config);

        assertEquals("SELECT time,site,reading FROM readings WHERE site = 'north'", queries.get(0));
        assertEquals(1, config.getInt(Key.TIME_COLUMN_POSITION));
    }

    @Test
    void tableWildcardSelectsAllColumns() {
        Configuration config = Configuration.from(baseParameters());
        config.set(Key.MODEL, "table");
        config.set(Key.TABLE, "readings");
        config.set(Key.COLUMN, Arrays.asList("*"));

        IoTDBReaderConfig.validateAndSetDefaults(config);

        assertEquals("SELECT * FROM readings", IoTDBReaderConfig.queries(config).get(0));
    }

    @Test
    void tableRequiresQueryOrTableAndColumn() {
        Configuration config = Configuration.from(baseParameters());
        config.set(Key.MODEL, "table");
        config.set(Key.TABLE, "readings");

        assertThrows(DataXException.class, () -> IoTDBReaderConfig.validateAndSetDefaults(config));
    }

    @Test
    void querySqlTakesPrecedenceOverColumn() {
        Configuration config = Configuration.from(baseParameters());
        config.set(Key.MODEL, "table");
        config.set(Key.TABLE, "readings");
        config.set(Key.COLUMN, Arrays.asList("site"));
        config.set(Key.QUERY_SQL, "SELECT time, reading FROM readings");

        IoTDBReaderConfig.validateAndSetDefaults(config);

        assertEquals("SELECT time, reading FROM readings", IoTDBReaderConfig.queries(config).get(0));
    }

    private static Map<String, Object> baseParameters() {
        Map<String, Object> parameters = new LinkedHashMap<String, Object>();
        parameters.put(Key.HOST, "127.0.0.1");
        parameters.put(Key.PORT, 6667);
        parameters.put(Key.USERNAME, "root");
        parameters.put(Key.PASSWORD, "root");
        parameters.put(Key.MODEL, "tree");
        parameters.put(Key.VERSION, "V_1_0");
        return parameters;
    }
}
