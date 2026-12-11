package com.alibaba.datax.plugin.unstructuredstorage.reader.json;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONPath;

/**
 * JSONPath 提取器
 * 使用 fastjson2 从 JSON 字符串中提取值
 */
public class JsonPathExtractor {

    /**
     * 从已解析的 JSON 对象中提取值（避免重复解析）
     *
     * @param jsonObj  已解析的 JSON 对象
     * @param jsonPath JSONPath 表达式
     * @return 提取结果
     *         - 普通路径: 值的字符串表示
     *         - 数组路径(含[*]): JSON 数组字符串
     *         - 路径不存在: null
     */
    public static String extract(Object jsonObj, String jsonPath) {
        if (jsonObj == null || jsonPath == null) {
            return null;
        }

        try {
            JSONPath path = JSONPath.of(jsonPath);
            Object result = path.eval(jsonObj);

            if (result == null) {
                return null;
            }

            if (jsonPath.contains("[*]")) {
                return JSON.toJSONString(result);
            } else {
                return result.toString();
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to extract value from JSON. path: " + jsonPath +
                    ", error: " + e.getMessage(), e);
        }
    }

    /**
     * 从 JSON 字符串中提取值
     *
     * @param jsonStr  JSON 字符串
     * @param jsonPath JSONPath 表达式
     * @return 提取结果
     *         - 普通路径: 值的字符串表示
     *         - 数组路径(含[*]): JSON 数组字符串
     *         - 路径不存在: null
     */
    public static String extract(String jsonStr, String jsonPath) {
        if (jsonStr == null || jsonPath == null) {
            return null;
        }
        return extract(JSON.parse(jsonStr), jsonPath);
    }

    /**
     * 从 JSON 字符串中提取值，并指定期望的类型
     *
     * @param jsonStr  JSON 字符串
     * @param jsonPath JSONPath 表达式
     * @param clazz    期望的返回类型
     * @param <T>      类型参数
     * @return 提取结果，类型转换失败返回 null
     */
    @SuppressWarnings("unchecked")
    public static <T> T extract(String jsonStr, String jsonPath, Class<T> clazz) {
        if (jsonStr == null || jsonPath == null) {
            return null;
        }

        try {
            Object jsonObj = JSON.parse(jsonStr);
            JSONPath path = JSONPath.of(jsonPath);
            Object result = path.eval(jsonObj);

            if (result == null) {
                return null;
            }

            // 尝试类型转换
            if (clazz.isInstance(result)) {
                return (T) result;
            }

            // 对于基本类型，尝试转换
            if (clazz == String.class) {
                return (T) result.toString();
            }

            return null;
        } catch (Exception e) {
            return null;
        }
    }
}
