package com.alibaba.datax.plugin.writer.iotdbwriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

final class IoTDBTableWriterConfig {
    final String table;
    final List<String> columnNames;
    final List<TSDataType> columnTypes;
    final List<ColumnCategory> columnCategories;
    final int timeColumnPosition;
    final int batchSize;

    private IoTDBTableWriterConfig(String table, List<String> columnNames,
                                   List<TSDataType> columnTypes, List<ColumnCategory> columnCategories,
                                   int timeColumnPosition, int batchSize) {
        this.table = table;
        this.columnNames = columnNames;
        this.columnTypes = columnTypes;
        this.columnCategories = columnCategories;
        this.timeColumnPosition = timeColumnPosition;
        this.batchSize = batchSize;
    }

    static IoTDBTableWriterConfig from(Configuration config) {
        return from(config, config.getInt(Key.TIME_COLUMN_POSITION, 0),
                config.getInt(Key.BATCH_SIZE, 1000));
    }

    private static IoTDBTableWriterConfig from(Configuration config, int timeColumnPosition,
                                              int batchSize) {
        String table = config.getString(Key.TABLE);
        require(table, Key.TABLE);

        List<Configuration> columns = config.getListConfiguration(Key.COLUMN);
        if (columns == null || columns.isEmpty()) {
            throw DataXException.asDataXException(IoTDBWriterErrorCode.REQUIRED_VALUE,
                    "column is required for model=table.");
        }

        List<String> names = new ArrayList<>(columns.size());
        List<TSDataType> types = new ArrayList<>(columns.size());
        List<ColumnCategory> categories = new ArrayList<>(columns.size());
        Set<String> uniqueNames = new HashSet<>();
        int configuredTimeColumnPosition = -1;
        for (int i = 0; i < columns.size(); i++) {
            Configuration column = columns.get(i);
            String name = column.getString("name");
            String rawType = column.getString("type");
            String rawCategory = column.getString("category");
            require(name, "column.name");
            require(rawType, "column.type");
            if (!uniqueNames.add(name.trim().toLowerCase(Locale.ROOT))) {
                throw invalid("column names must be unique: " + name);
            }

            TSDataType type;
            try {
                type = TSDataType.valueOf(rawType.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw invalid("Unsupported IoTDB column type: " + rawType);
            }
            if ("time".equalsIgnoreCase(name.trim())) {
                if (type != TSDataType.TIMESTAMP) {
                    throw invalid("The special time column must use type TIMESTAMP.");
                }
                if (rawCategory != null && !rawCategory.trim().isEmpty()) {
                    throw invalid("The special time column must not have a category.");
                }
                configuredTimeColumnPosition = i;
                continue;
            }
            require(rawCategory, "column.category");
            if (!isSupported(type)) {
                throw invalid("Unsupported IoTDB column type: " + rawType);
            }

            ColumnCategory category;
            try {
                category = ColumnCategory.valueOf(rawCategory.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw invalid("column.category supports TAG, ATTRIBUTE, and FIELD only.");
            }
            if (category != ColumnCategory.TAG && category != ColumnCategory.ATTRIBUTE
                    && category != ColumnCategory.FIELD) {
                throw invalid("column.category supports TAG, ATTRIBUTE, and FIELD only.");
            }

            names.add(name.trim());
            types.add(type);
            categories.add(category);
        }
        if (names.isEmpty()) {
            throw invalid("column must contain at least one non-time table column.");
        }
        if (configuredTimeColumnPosition >= 0) {
            timeColumnPosition = configuredTimeColumnPosition;
        }
        if (timeColumnPosition > names.size()) {
            throw invalid("timeColumnPosition must be within the input record width.");
        }
        return new IoTDBTableWriterConfig(table.trim(), names, types, categories,
                timeColumnPosition, batchSize);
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
            case BLOB:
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
