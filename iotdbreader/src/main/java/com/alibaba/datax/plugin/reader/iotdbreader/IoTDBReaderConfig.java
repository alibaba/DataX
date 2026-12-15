package com.alibaba.datax.plugin.reader.iotdbreader;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.apache.iotdb.isession.util.Version;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

final class IoTDBReaderConfig {
    private IoTDBReaderConfig() {
    }

    static void validateAndSetDefaults(Configuration config) {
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
        int fetchSize = config.getInt(Key.FETCH_SIZE, 10000);
        if (fetchSize < 1) {
            throw invalid("fetchSize must be greater than zero.");
        }
        int timePosition = config.getInt(Key.TIME_COLUMN_POSITION, 0);
        if (timePosition < 0) {
            throw invalid("timeColumnPosition cannot be negative.");
        }
        long queryTimeout = config.getLong(Key.QUERY_TIMEOUT_MS, 60000L);
        if (queryTimeout < 1) {
            throw invalid("queryTimeoutMs must be greater than zero.");
        }
        config.set(Key.FETCH_SIZE, fetchSize);
        config.set(Key.TIME_COLUMN_POSITION, timePosition);
        config.set(Key.QUERY_TIMEOUT_MS, queryTimeout);

        if ("tree".equals(model)) {
            String version = config.getString(Key.VERSION, Version.V_1_0.name());
            try {
                Version.valueOf(version);
            } catch (IllegalArgumentException e) {
                throw invalid("version must be a supported IoTDB session protocol version.");
            }
            config.set(Key.VERSION, version);
        }

        queries(config);
    }

    static List<String> queries(Configuration config) {
        List<String> configuredQueries = config.getList(Key.QUERY_SQLS, String.class);
        if (configuredQueries != null && !configuredQueries.isEmpty()) {
            List<String> queries = new ArrayList<>(configuredQueries.size());
            for (String query : configuredQueries) {
                if (query == null || query.trim().isEmpty()) {
                    throw invalid("querySqls cannot contain an empty statement.");
                }
                queries.add(query.trim());
            }
            return queries;
        }

        String query = config.getString(Key.QUERY_SQL);
        if (query != null && !query.trim().isEmpty()) {
            return Collections.singletonList(query.trim());
        }

        boolean tableModel = "table".equals(config.getString(Key.MODEL, "tree"));
        String source = tableModel ? config.getString(Key.TABLE) : config.getString(Key.DEVICE);
        List<String> configuredColumns = config.getList(Key.COLUMN, String.class);
        if (tableModel) {
            if (isBlank(source) || configuredColumns == null || configuredColumns.isEmpty()) {
                throw DataXException.asDataXException(IoTDBReaderErrorCode.REQUIRED_VALUE,
                        "model=table requires querySql, querySqls, or table and column.");
            }
        } else {
            require(source, Key.DEVICE);
            if (configuredColumns == null || configuredColumns.isEmpty()) {
                configuredColumns = config.getList(Key.MEASUREMENTS, String.class);
            }
            if (configuredColumns == null || configuredColumns.isEmpty()) {
                throw DataXException.asDataXException(IoTDBReaderErrorCode.REQUIRED_VALUE,
                        "column or measurements is required when querySql and querySqls are empty.");
            }
        }

        Set<String> uniqueNames = new HashSet<>();
        boolean hasWildcard = false;
        int configuredTimePosition = -1;
        List<String> selectedColumns = new ArrayList<>(configuredColumns.size());
        for (int i = 0; i < configuredColumns.size(); i++) {
            String column = configuredColumns.get(i);
            if (isBlank(column)) {
                throw invalid("column and measurements cannot contain an empty name.");
            }
            String name = column.trim();
            if (!uniqueNames.add(name.toLowerCase(Locale.ROOT))) {
                throw invalid("column and measurements must not contain duplicate names: " + name);
            }
            if ("time".equalsIgnoreCase(name)) {
                configuredTimePosition = i;
            } else if ("*".equals(name)) {
                hasWildcard = true;
            } else {
                selectedColumns.add(name);
            }
        }
        if (hasWildcard && !selectedColumns.isEmpty()) {
            throw invalid("'*' cannot be combined with named columns.");
        }
        if (hasWildcard && configuredTimePosition >= 0) {
            throw invalid("'*' cannot be combined with time in column; use timeColumnPosition instead.");
        }
        if (selectedColumns.isEmpty() && !hasWildcard) {
            throw invalid("column must include at least one data column in addition to time.");
        }
        if (configuredTimePosition >= 0) {
            config.set(Key.TIME_COLUMN_POSITION, configuredTimePosition);
        }

        // Tree 查询的时间戳由行时间提供；Table 模型的 time 是普通列，需要显式投影，
        // 之后由 RecordMapper 按 timeColumnPosition 摆放。
        String projection = hasWildcard ? "*" : String.join(",", selectedColumns);
        if (tableModel && !hasWildcard) {
            projection = "time," + projection;
        }
        StringBuilder sql = new StringBuilder("SELECT ").append(projection)
                .append(" FROM ").append(source.trim());
        String where = config.getString(Key.WHERE);
        if (!isBlank(where)) {
            sql.append(" WHERE ").append(where.trim());
        }
        return Collections.singletonList(sql.toString());
    }

    private static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    private static void require(String value, String key) {
        if (value == null || value.trim().isEmpty()) {
            throw DataXException.asDataXException(IoTDBReaderErrorCode.REQUIRED_VALUE,
                    "The parameter [" + key + "] is required.");
        }
    }

    private static DataXException invalid(String message) {
        return DataXException.asDataXException(IoTDBReaderErrorCode.ILLEGAL_VALUE, message);
    }
}
