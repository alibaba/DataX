package com.alibaba.datax.plugin.writer.iotdbwriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.apache.tsfile.enums.TSDataType;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

final class IoTDBTreeWriterConfig {
    final List<String> columnNames;
    final List<TSDataType> columnTypes;
    final int timeColumnPosition;

    private IoTDBTreeWriterConfig(List<String> columnNames, List<TSDataType> columnTypes,
                                  int timeColumnPosition) {
        this.columnNames = columnNames;
        this.columnTypes = columnTypes;
        this.timeColumnPosition = timeColumnPosition;
    }

    static IoTDBTreeWriterConfig from(Configuration config) {
        List<Configuration> columns = config.getListConfiguration(Key.COLUMN);
        if (columns == null) {
            return null;
        }
        if (columns.isEmpty()) {
            // Older jobs sometimes carried an empty column placeholder. Keep
            // treating it as absent so they continue through measurements.
            return null;
        }

        List<String> names = new ArrayList<>(columns.size());
        List<TSDataType> types = new ArrayList<>(columns.size());
        Set<String> uniqueNames = new HashSet<>();
        int timeColumnPosition = -1;
        for (int i = 0; i < columns.size(); i++) {
            Configuration column = columns.get(i);
            String name = column.getString("name");
            String rawType = column.getString("type");
            require(name, "column.name");
            require(rawType, "column.type");
            String normalizedName = name.trim();
            if (!uniqueNames.add(normalizedName.toLowerCase(Locale.ROOT))) {
                throw invalid("column names must be unique: " + name);
            }
            if ("time".equalsIgnoreCase(normalizedName)) {
                if (typeForTime(rawType) != TSDataType.TIMESTAMP) {
                    throw invalid("The special time column must use type TIMESTAMP.");
                }
                timeColumnPosition = i;
                continue;
            }

            TSDataType type;
            try {
                type = TSDataType.valueOf(rawType.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw invalid("Unsupported IoTDB column type: " + rawType);
            }
            if (!isSupported(type)) {
                throw invalid("Unsupported Tree model column type: " + rawType);
            }
            names.add(normalizedName);
            types.add(type);
        }
        if (names.isEmpty()) {
            throw invalid("column must contain at least one non-time measurement.");
        }
        return new IoTDBTreeWriterConfig(names, types, timeColumnPosition);
    }

    private static TSDataType typeForTime(String rawType) {
        try {
            return TSDataType.valueOf(rawType.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw invalid("The special time column must use type TIMESTAMP.");
        }
    }

    private static boolean isSupported(TSDataType type) {
        switch (type) {
            case BOOLEAN:
            case INT32:
            case INT64:
            case TIMESTAMP:
            case FLOAT:
            case DOUBLE:
            case STRING:
            case TEXT:
            case DATE:
                return true;
            default:
                return false;
        }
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
