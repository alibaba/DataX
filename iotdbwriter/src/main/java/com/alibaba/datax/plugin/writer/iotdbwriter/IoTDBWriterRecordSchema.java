package com.alibaba.datax.plugin.writer.iotdbwriter;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;

/**
 * Column-name metadata shared by IoTDB Reader and Writer records.
 *
 * <p>Key 和 {@code "v1|"} + Base64 编码格式与 iotdbreader 的 IoTDBReaderRecordMapper 保持一致
 * （两个插件互不依赖，无法共享代码）。改动这里必须同步修改 reader 侧。</p>
 */
final class IoTDBWriterRecordSchema {
    static final String COLUMN_NAMES_META_KEY = "datax.iotdb.schema.columnNames.v1";

    private IoTDBWriterRecordSchema() {
    }

    static final class Mapping {
        final int timeColumnIndex;
        final int[] valueColumnIndexes;

        private Mapping(int timeColumnIndex, int[] valueColumnIndexes) {
            this.timeColumnIndex = timeColumnIndex;
            this.valueColumnIndexes = valueColumnIndexes;
        }
    }

    static final class Contract {
        private final List<String> targetColumnNames;
        private final int fallbackTimeColumnPosition;
        private String sourceSchema;
        private Mapping sourceMapping;
        private boolean recordsWithoutMetadata;

        Contract(List<String> targetColumnNames, int fallbackTimeColumnPosition) {
            this.targetColumnNames = targetColumnNames == null
                    ? null : new ArrayList<>(targetColumnNames);
            this.fallbackTimeColumnPosition = fallbackTimeColumnPosition;
        }

        Mapping resolve(Record record) {
            Map<String, String> metadata = record.getMeta();
            String encodedSchema = metadata == null ? null : metadata.get(COLUMN_NAMES_META_KEY);
            if (encodedSchema == null) {
                if (sourceSchema != null) {
                    throw schemaError("Column-name metadata disappeared during the DataX job.");
                }
                recordsWithoutMetadata = true;
                // 位置对齐时时间列位置只能来自配置，越界会退化成“时间列为空”的脏数据，提前报清楚。
                if (record.getColumnNumber() > 0 && fallbackTimeColumnPosition >= record.getColumnNumber()) {
                    throw schemaError("timeColumnPosition " + fallbackTimeColumnPosition
                            + " is outside the input Record of " + record.getColumnNumber()
                            + " columns; check timeColumnPosition and column.");
                }
                return positionalMapping();
            }
            if (recordsWithoutMetadata) {
                throw schemaError("Column-name metadata is missing from some input records.");
            }
            if (sourceSchema != null) {
                if (!sourceSchema.equals(encodedSchema)) {
                    throw schemaError("Input column-name metadata changed during the DataX job.");
                }
                if (record.getColumnNumber() != sourceMappingColumnCount()) {
                    throw schemaError("Input Record width does not match its column-name metadata.");
                }
                return sourceMapping;
            }

            List<String> sourceColumnNames = decode(encodedSchema);
            if (record.getColumnNumber() != sourceColumnNames.size()) {
                throw schemaError("Input Record width " + record.getColumnNumber()
                        + " does not match its column-name metadata width "
                        + sourceColumnNames.size() + ".");
            }
            sourceMapping = createMapping(sourceColumnNames);
            sourceSchema = encodedSchema;
            return sourceMapping;
        }

        private int sourceMappingColumnCount() {
            return sourceMapping.valueColumnIndexes.length + 1;
        }

        private Mapping positionalMapping() {
            if (targetColumnNames == null) {
                return new Mapping(fallbackTimeColumnPosition, new int[0]);
            }
            int[] valueIndexes = new int[targetColumnNames.size()];
            int inputIndex = 0;
            for (int i = 0; i < valueIndexes.length; i++) {
                if (inputIndex == fallbackTimeColumnPosition) {
                    inputIndex++;
                }
                valueIndexes[i] = inputIndex++;
            }
            return new Mapping(fallbackTimeColumnPosition, valueIndexes);
        }

        private Mapping createMapping(List<String> sourceColumnNames) {
            if (targetColumnNames == null) {
                throw schemaError("Cannot validate named input columns because the writer column schema is missing.");
            }
            Map<String, Integer> sourceIndexes = new LinkedHashMap<>();
            for (int i = 0; i < sourceColumnNames.size(); i++) {
                String name = sourceColumnNames.get(i);
                String key = normalize(name);
                if (key.isEmpty()) {
                    throw schemaError("Input column names must not be empty.");
                }
                if (sourceIndexes.put(key, i) != null) {
                    throw schemaError("Input column names must be unique, but found [" + name + "].");
                }
            }

            LinkedHashSet<String> expectedNames = new LinkedHashSet<>();
            expectedNames.add("time");
            for (String name : targetColumnNames) {
                String key = normalize(name);
                if (key.isEmpty() || "time".equals(key)) {
                    throw schemaError("Writer data columns must have a non-empty name other than time.");
                }
                if (!expectedNames.add(key)) {
                    throw schemaError("Writer column names must be unique, but found [" + name + "].");
                }
            }

            LinkedHashSet<String> missing = new LinkedHashSet<>(expectedNames);
            missing.removeAll(sourceIndexes.keySet());
            LinkedHashSet<String> unexpected = new LinkedHashSet<>(sourceIndexes.keySet());
            unexpected.removeAll(expectedNames);
            if (!missing.isEmpty() || !unexpected.isEmpty()) {
                throw schemaError("Input column names do not match the IoTDB writer schema. Missing columns: "
                        + missing + ". Unexpected columns: " + unexpected + ".");
            }

            int timeIndex = sourceIndexes.get("time");
            int[] valueIndexes = new int[targetColumnNames.size()];
            for (int i = 0; i < targetColumnNames.size(); i++) {
                valueIndexes[i] = sourceIndexes.get(normalize(targetColumnNames.get(i)));
            }
            return new Mapping(timeIndex, valueIndexes);
        }
    }

    private static List<String> decode(String encoded) {
        if (!encoded.startsWith("v1|")) {
            throw schemaError("Unsupported or malformed IoTDB column-name metadata.");
        }
        String payload = encoded.substring(3);
        if (payload.isEmpty()) {
            throw schemaError("IoTDB column-name metadata is empty.");
        }
        String[] values = payload.split(",", -1);
        List<String> names = new ArrayList<>(values.length);
        try {
            for (String value : values) {
                names.add(new String(Base64.getUrlDecoder().decode(value), StandardCharsets.UTF_8));
            }
        } catch (IllegalArgumentException e) {
            throw schemaError("Malformed IoTDB column-name metadata.");
        }
        return names;
    }

    static String encode(List<String> columnNames) {
        StringBuilder encoded = new StringBuilder("v1|");
        for (int i = 0; i < columnNames.size(); i++) {
            if (i > 0) {
                encoded.append(',');
            }
            encoded.append(Base64.getUrlEncoder().withoutPadding().encodeToString(
                    columnNames.get(i).getBytes(StandardCharsets.UTF_8)));
        }
        return encoded.toString();
    }

    private static String normalize(String name) {
        return name == null ? "" : name.trim().toLowerCase(Locale.ROOT);
    }

    private static DataXException schemaError(String message) {
        return DataXException.asDataXException(IoTDBWriterErrorCode.ILLEGAL_VALUE, message);
    }
}
