package com.alibaba.datax.plugin.writer.iotdbwriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.apache.iotdb.isession.util.Version;

import java.util.List;
import java.util.Locale;

/** Validates the parameters shared by the Tree and Table writer modes and fills in defaults. */
final class IoTDBWriterConfig {
    private IoTDBWriterConfig() {
    }

    static String validateAndSetDefaults(Configuration config) {
        String model = config.getString(Key.MODEL, "tree").trim().toLowerCase(Locale.ROOT);
        if (!"tree".equals(model) && !"table".equals(model)) {
            throw invalid("model must be either 'tree' or 'table'.");
        }
        config.set(Key.MODEL, model);
        require(config.getString(Key.HOST), Key.HOST);
        require(config.getString(Key.USERNAME), Key.USERNAME);
        require(config.getString(Key.PASSWORD), Key.PASSWORD);

        int port = config.getInt(Key.PORT, -1);
        if (port < 1 || port > 65535) {
            throw invalid("port must be between 1 and 65535.");
        }
        int batchSize = config.getInt(Key.BATCH_SIZE, 1000);
        if (batchSize < 1) {
            throw invalid("batchSize must be greater than zero.");
        }
        int timeColumnPosition = config.getInt(Key.TIME_COLUMN_POSITION, 0);
        if (timeColumnPosition < 0) {
            throw invalid("timeColumnPosition cannot be negative.");
        }
        long queryTimeoutMs = config.getLong(Key.QUERY_TIMEOUT_MS, 60000L);
        if (queryTimeoutMs < 1) {
            throw invalid("queryTimeoutMs must be greater than zero.");
        }
        config.set(Key.BATCH_SIZE, batchSize);
        config.set(Key.QUERY_TIMEOUT_MS, queryTimeoutMs);

        if ("table".equals(model)) {
            config.set(Key.TIME_COLUMN_POSITION, timeColumnPosition);
            IoTDBTableWriterConfig tableConfig = IoTDBTableWriterConfig.from(config);
            config.set(Key.TIME_COLUMN_POSITION, tableConfig.timeColumnPosition);
            return model;
        }

        String version = config.getString(Key.VERSION, Version.V_1_0.name());
        try {
            Version.valueOf(version);
        } catch (IllegalArgumentException e) {
            throw invalid("version must be a supported IoTDB session protocol version.");
        }
        config.set(Key.VERSION, version);
        require(config.getString(Key.DEVICE), Key.DEVICE);

        IoTDBTreeWriterConfig treeConfig = IoTDBTreeWriterConfig.from(config);
        int measurementCount;
        if (treeConfig != null) {
            if (treeConfig.timeColumnPosition >= 0) {
                timeColumnPosition = treeConfig.timeColumnPosition;
            }
            measurementCount = treeConfig.columnNames.size();
        } else {
            List<String> measurements = config.getList(Key.MEASUREMENTS, String.class);
            if (measurements == null || measurements.isEmpty()) {
                throw DataXException.asDataXException(IoTDBWriterErrorCode.REQUIRED_VALUE,
                        "column or measurements is required for model=tree.");
            }
            measurementCount = measurements.size();
        }
        if (timeColumnPosition > measurementCount) {
            throw invalid("timeColumnPosition must be within the input record width.");
        }
        config.set(Key.TIME_COLUMN_POSITION, timeColumnPosition);
        return model;
    }

    private static void require(String value, String key) {
        if (value == null || value.trim().isEmpty()) {
            throw DataXException.asDataXException(IoTDBWriterErrorCode.REQUIRED_VALUE,
                    "The parameter [" + key + "] is required.");
        }
    }

    private static DataXException invalid(String message) {
        return DataXException.asDataXException(IoTDBWriterErrorCode.ILLEGAL_VALUE, message);
    }
}
