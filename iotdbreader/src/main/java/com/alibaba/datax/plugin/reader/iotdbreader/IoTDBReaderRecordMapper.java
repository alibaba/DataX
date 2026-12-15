package com.alibaba.datax.plugin.reader.iotdbreader;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.BytesColumn;
import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.read.common.Field;
import org.apache.tsfile.read.common.RowRecord;
import org.apache.tsfile.utils.Binary;

import java.sql.Date;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Locale;

final class IoTDBReaderRecordMapper {
    /**
     * 列名 metadata 的 Key 和编码格式，与 iotdbwriter 的 IoTDBWriterRecordSchema 保持一致
     * （两个插件互不依赖，无法共享代码）。改动这里必须同步修改 writer 侧。
     */
    static final String COLUMN_NAMES_META_KEY = "datax.iotdb.schema.columnNames.v1";

    private IoTDBReaderRecordMapper() {
    }

    static void append(RowRecord row, Record record, List<String> columnNames,
                       List<String> columnTypes, int timeColumnPosition) {
        List<Field> fields = row.getFields();
        List<Integer> metadataIndexes = metadataIndexes(columnNames, fields.size());
        int timeFieldIndex = timeFieldIndex(columnNames, fields.size());
        boolean emitTime = hasTimeColumn(columnNames);
        int valueCount = fields.size() - (timeFieldIndex >= 0 ? 1 : 0);
        if (emitTime && timeColumnPosition > valueCount) {
            throw new IllegalArgumentException("timeColumnPosition exceeds the query result width.");
        }

        long timestamp = row.getTimestamp();
        if (timeFieldIndex >= 0) {
            int metadataIndex = metadataIndexes.get(timeFieldIndex);
            TSDataType type = fieldType(fields.get(timeFieldIndex), columnTypes, metadataIndex);
            timestamp = timestampValue(fields.get(timeFieldIndex), type, timestamp);
        }

        int outputIndex = 0;
        for (int fieldIndex = 0; fieldIndex <= fields.size(); fieldIndex++) {
            if (emitTime && outputIndex == timeColumnPosition) {
                record.addColumn(new DateColumn(timestamp));
                outputIndex++;
            }
            if (fieldIndex < fields.size() && fieldIndex != timeFieldIndex) {
                int metadataIndex = metadataIndexes.get(fieldIndex);
                TSDataType fallbackType = fieldType(fields.get(fieldIndex), columnTypes, metadataIndex);
                record.addColumn(toColumn(fields.get(fieldIndex), fallbackType));
                outputIndex++;
            }
        }
    }

    static List<String> outputColumnNames(List<String> columnNames, int fieldCount,
                                          int timeColumnPosition) {
        if (columnNames == null || columnNames.isEmpty()) {
            return Collections.emptyList();
        }
        List<Integer> indexes = metadataIndexes(columnNames, fieldCount);
        int timeFieldIndex = timeFieldIndex(columnNames, fieldCount);
        List<String> outputNames = new ArrayList<>(fieldCount + 1);
        for (int fieldIndex = 0; fieldIndex < fieldCount; fieldIndex++) {
            if (fieldIndex != timeFieldIndex) {
                int metadataIndex = indexes.get(fieldIndex);
                if (metadataIndex < 0 || metadataIndex >= columnNames.size()) {
                    return Collections.emptyList();
                }
                outputNames.add(columnNames.get(metadataIndex));
            }
        }
        if (!hasTimeColumn(columnNames)) {
            return outputNames;
        }
        if (timeColumnPosition < 0 || timeColumnPosition > outputNames.size()) {
            throw new IllegalArgumentException("timeColumnPosition exceeds the query result width.");
        }
        outputNames.add(timeColumnPosition, "time");
        return outputNames;
    }

    /**
     * Tree 查询返回的列名是完整路径（root.sg.d1.s1），而 Writer 按测点名（s1）匹配。
     * 配置了 device 时去掉该前缀；否则当所有非 time 列都位于同一设备下时去掉该公共设备路径。
     * 跨设备或聚合表达式（如 count(root.sg.d1.s1)）保持原样。
     */
    static List<String> stripTreeDevicePrefix(List<String> names, String device) {
        if (names == null || names.isEmpty()) {
            return names;
        }
        String prefix = device == null || device.trim().isEmpty() ? null : device.trim() + ".";
        if (prefix == null) {
            String commonParent = null;
            for (String name : names) {
                if ("time".equalsIgnoreCase(name)) {
                    continue;
                }
                int lastDot = lastPathSeparator(name);
                if (!name.startsWith("root.") || lastDot < 0) {
                    return names;
                }
                String parent = name.substring(0, lastDot);
                if (commonParent == null) {
                    commonParent = parent;
                } else if (!commonParent.equals(parent)) {
                    return names;
                }
            }
            if (commonParent == null) {
                return names;
            }
            prefix = commonParent + ".";
        }
        List<String> normalized = new ArrayList<>(names.size());
        for (String name : names) {
            if ("time".equalsIgnoreCase(name)) {
                normalized.add("time");
            } else if (name.regionMatches(true, 0, prefix, 0, prefix.length())) {
                normalized.add(name.substring(prefix.length()));
            } else {
                normalized.add(name);
            }
        }
        return normalized;
    }

    /** 最后一个不在反引号内的 '.'，反引号包裹的节点名本身可以含 '.'。 */
    private static int lastPathSeparator(String path) {
        boolean quoted = false;
        int last = -1;
        for (int i = 0; i < path.length(); i++) {
            char c = path.charAt(i);
            if (c == '`') {
                quoted = !quoted;
            } else if (c == '.' && !quoted) {
                last = i;
            }
        }
        return last;
    }

    static Map<String, String> columnNamesMetadata(List<String> outputColumnNames) {
        if (outputColumnNames == null || outputColumnNames.isEmpty()) {
            return null;
        }
        StringBuilder encoded = new StringBuilder("v1|");
        for (int i = 0; i < outputColumnNames.size(); i++) {
            String name = outputColumnNames.get(i);
            if (name == null || name.trim().isEmpty()) {
                return null;
            }
            if (i > 0) {
                encoded.append(',');
            }
            encoded.append(Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(name.getBytes(StandardCharsets.UTF_8)));
        }
        Map<String, String> meta = new LinkedHashMap<>();
        meta.put(COLUMN_NAMES_META_KEY, encoded.toString());
        return Collections.unmodifiableMap(meta);
    }

    private static List<Integer> metadataIndexes(List<String> columnNames, int fieldCount) {
        List<Integer> indexes = new ArrayList<>(fieldCount);
        if (columnNames == null || columnNames.isEmpty()) {
            for (int i = 0; i < fieldCount; i++) {
                indexes.add(i);
            }
            return indexes;
        }
        int timeIndex = findTimeColumn(columnNames);
        if (columnNames.size() == fieldCount) {
            for (int i = 0; i < fieldCount; i++) {
                indexes.add(i);
            }
        } else if (timeIndex >= 0 && columnNames.size() - 1 == fieldCount) {
            for (int i = 0; i < columnNames.size(); i++) {
                if (i != timeIndex) {
                    indexes.add(i);
                }
            }
        } else if (timeIndex == 0 && columnNames.size() > fieldCount) {
            for (int i = 0; i < fieldCount; i++) {
                indexes.add(i + 1);
            }
        } else {
            for (int i = 0; i < fieldCount; i++) {
                indexes.add(i);
            }
        }
        return indexes;
    }

    private static int timeFieldIndex(List<String> columnNames, int fieldCount) {
        if (columnNames == null || columnNames.size() != fieldCount) {
            return -1;
        }
        return findTimeColumn(columnNames);
    }

    /**
     * 查询结果没有 time 列（如不带 GROUP BY 的聚合）时不注入时间戳，避免输出无意义的行时间。
     * 列名元数据缺失时沿用旧行为，始终输出时间列。
     */
    private static boolean hasTimeColumn(List<String> columnNames) {
        return columnNames == null || columnNames.isEmpty() || findTimeColumn(columnNames) >= 0;
    }

    private static int findTimeColumn(List<String> columnNames) {
        if (columnNames == null) {
            return -1;
        }
        for (int i = 0; i < columnNames.size(); i++) {
            if ("time".equalsIgnoreCase(columnNames.get(i))) {
                return i;
            }
        }
        return -1;
    }

    private static TSDataType fieldType(Field field, List<String> columnTypes, int metadataIndex) {
        if (field != null && field.getDataType() != null) {
            return field.getDataType();
        }
        if (columnTypes != null && metadataIndex >= 0 && metadataIndex < columnTypes.size()) {
            try {
                return TSDataType.valueOf(columnTypes.get(metadataIndex).trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException ignored) {
                return null;
            }
        }
        return null;
    }

    private static long timestampValue(Field field, TSDataType type, long fallback) {
        if (field == null || type == null) {
            return fallback;
        }
        if (type == TSDataType.DATE) {
            return Date.valueOf(field.getDateV()).toLocalDate().atStartOfDay()
                    .toInstant(ZoneOffset.UTC).toEpochMilli();
        }
        switch (type) {
            case INT32:
                return field.getIntV();
            case INT64:
            case TIMESTAMP:
                return field.getLongV();
            default:
                throw new IllegalArgumentException("The selected time column is not an integer timestamp.");
        }
    }

    private static Column toColumn(Field field, TSDataType fallbackType) {
        TSDataType type = field == null ? null : field.getDataType();
        if (type == null) {
            type = fallbackType;
        }
        if (type == null) {
            throw new IllegalArgumentException("Cannot determine the IoTDB type of a null result value.");
        }
        if (field == null || field.getDataType() == null) {
            return nullColumn(type);
        }

        switch (type) {
            case BOOLEAN:
                return new BoolColumn(field.getBoolV());
            case INT32:
                return new LongColumn((long) field.getIntV());
            case INT64:
            case TIMESTAMP:
                return new LongColumn(field.getLongV());
            case FLOAT:
                return new DoubleColumn((double) field.getFloatV());
            case DOUBLE:
                return new DoubleColumn(field.getDoubleV());
            case STRING:
            case TEXT:
                return new StringColumn(field.getStringValue());
            case DATE:
                return new DateColumn(Date.valueOf(field.getDateV()));
            case BLOB:
                Binary binary = field.getBinaryV();
                return new BytesColumn(binary == null ? null : binary.getValues());
            default:
                throw new IllegalArgumentException("Unsupported IoTDB result type: " + type);
        }
    }

    private static Column nullColumn(TSDataType type) {
        switch (type) {
            case BOOLEAN:
                return new BoolColumn((Boolean) null);
            case INT32:
            case INT64:
            case TIMESTAMP:
                return new LongColumn((Long) null);
            case FLOAT:
            case DOUBLE:
                return new DoubleColumn((Double) null);
            case STRING:
            case TEXT:
                return new StringColumn((String) null);
            case DATE:
                return new DateColumn((Long) null);
            case BLOB:
                return new BytesColumn((byte[]) null);
            default:
                throw new IllegalArgumentException("Unsupported null IoTDB result type: " + type);
        }
    }
}
