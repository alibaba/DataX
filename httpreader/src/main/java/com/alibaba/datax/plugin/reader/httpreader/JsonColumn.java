package com.alibaba.datax.plugin.reader.httpreader;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson2.JSONObject;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Locale;

import static com.alibaba.datax.plugin.reader.httpreader.HttpReaderErrorCode.CONFIG;
import static com.alibaba.datax.plugin.reader.httpreader.HttpReaderErrorCode.RESPONSE;

final class JsonColumn {
    private final String name;
    private final String[] path;
    private final String type;

    JsonColumn(Configuration config) {
        name = config.getString("name");
        if (name == null || name.trim().isEmpty()) {
            throw CONFIG.error("column.name is required");
        }
        path = path(name);
        type = config.getString("type", "string").toLowerCase(Locale.ROOT);
        if (!type.equals("string") && !type.equals("long") && !type.equals("double") && !type.equals("bool")) {
            throw CONFIG.error("Unsupported column type for " + name);
        }
    }

    static String[] path(String name) {
        if (name == null || name.isEmpty()) {
            return new String[0];
        }
        String[] parts = name.split("\\.", -1);
        for (String part : parts) {
            if (part.trim().isEmpty()) {
                throw CONFIG.error("Empty JSON path component");
            }
        }
        return parts;
    }

    static Object lookup(Object value, String[] path) {
        for (String key : path) {
            if (value == null) {
                return null;
            }
            if (!(value instanceof JSONObject)) {
                throw RESPONSE.error("Expected a JSON object at " + key);
            }
            value = ((JSONObject) value).get(key);
        }
        return value;
    }

    Column read(JSONObject row) {
        Object value = lookup(row, path);
        String text = value == null ? null : value.toString();
        try {
            switch (type) {
                case "long":
                    return text == null ? new LongColumn() : new LongColumn(new BigInteger(text));
                case "double":
                    return text == null ? new DoubleColumn() : new DoubleColumn(new BigDecimal(text));
                case "bool":
                    if (text != null && !"true".equalsIgnoreCase(text) && !"false".equalsIgnoreCase(text)) {
                        throw RESPONSE.error("Expected boolean in column " + name);
                    }
                    return new BoolColumn(text);
                default:
                    return new StringColumn(text);
            }
        } catch (NumberFormatException e) {
            throw RESPONSE.error("Expected " + type + " in column " + name);
        }
    }
}
