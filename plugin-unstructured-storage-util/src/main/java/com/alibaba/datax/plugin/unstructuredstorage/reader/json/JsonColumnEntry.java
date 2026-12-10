package com.alibaba.datax.plugin.unstructuredstorage.reader.json;

import com.alibaba.fastjson2.JSONPath;

/**
 * JSON 列配置类
 * 用于 JSON/JSONL 格式的列配置，支持 JSONPath 提取。
 * JSONPath 在 init() 时预编译并缓存。
 */
public class JsonColumnEntry {

    /**
     * 输出列名
     */
    private String name;

    /**
     * JSONPath 表达式
     * 示例: "$.id", "$.user.name", "$.items[*].price"
     * 支持 [*] 表示数组展开（一拆多）
     */
    private String jsonPath;

    /**
     * 数据类型: STRING, LONG, DOUBLE, BOOLEAN, DATE
     */
    private String type;

    /**
     * 日期格式（仅 type=DATE 时有效）
     */
    private String format;

    /**
     * 空值/无效值处理策略
     */
    private String nullOrInvalidDataAction;

    /**
     * 默认值（仅 nullOrInvalidDataAction=DEFAULT_VALUE 时有效）
     */
    private String defaultValue;

    /**
     * 常量值（与 jsonPath 二选一）
     */
    private String value;

    /**
     * 是否为数组数据（自动从 jsonPath 中检测 [*]）
     */
    private boolean arrayData;

    /**
     * 预编译的 JSONPath，init() 时编译，运行时复用
     */
    private transient JSONPath compiledPath;

    /**
     * 当 jsonPath 含 [*] 时，到最后一个 [*] 为止（含）的前缀。
     * 例: "$[*].id" → "$[*]", "$.items[*].x" → "$.items[*]", "$.items[*]" → "$.items[*]"
     */
    private String arrayPrefix;

    /**
     * 当 jsonPath 含 [*] 时，最后一个 [*] 之后的相对子路径（可能为空）。
     * 例: "$[*].id" → ".id", "$.items[*].x" → ".x", "$.items[*]" → ""
     */
    private String arraySubPath;

    /**
     * 预编译的前缀 JSONPath（含末尾 [*]），运行时用来一次性提取父数组并保留长度。
     */
    private transient JSONPath compiledPrefixPath;

    /**
     * 预编译的子路径 JSONPath（前置 $），用来对父数组的每个元素求值。
     * 当 arraySubPath 为空时为 null（即“裸 [*]”列，按 singleton 行为处理）。
     */
    private transient JSONPath compiledSubPath;

    /**
     * 初始化，设置默认值、自动检测 arrayData、预编译 JSONPath
     */
    public void init() {
        if (nullOrInvalidDataAction == null) {
            nullOrInvalidDataAction = "AS_NULL";
        }
        this.arrayData = jsonPath != null && jsonPath.contains("[*]");
        // 预编译 JSONPath，运行时复用避免重复编译
        if (jsonPath != null) {
            this.compiledPath = JSONPath.of(jsonPath);
            if (this.arrayData) {
                int idx = jsonPath.lastIndexOf("[*]");
                this.arrayPrefix = jsonPath.substring(0, idx + 3);
                this.arraySubPath = jsonPath.substring(idx + 3);
                this.compiledPrefixPath = JSONPath.of(this.arrayPrefix);
                if (!this.arraySubPath.isEmpty()) {
                    this.compiledSubPath = JSONPath.of("$" + this.arraySubPath);
                }
            }
        }
    }

    /**
     * 是否为常量列（有 value 无 jsonPath）
     */
    public boolean isConstant() {
        return jsonPath == null && value != null;
    }

    // Getters and Setters

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getJsonPath() {
        return jsonPath;
    }

    public void setJsonPath(String jsonPath) {
        this.jsonPath = jsonPath;
    }

    public String getValue() {
        return value;
    }

    public void setValue(String value) {
        this.value = value;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public String getFormat() {
        return format;
    }

    public void setFormat(String format) {
        this.format = format;
    }

    public String getNullOrInvalidDataAction() {
        return nullOrInvalidDataAction;
    }

    public void setNullOrInvalidDataAction(String nullOrInvalidDataAction) {
        this.nullOrInvalidDataAction = nullOrInvalidDataAction;
    }

    public String getDefaultValue() {
        return defaultValue;
    }

    public void setDefaultValue(String defaultValue) {
        this.defaultValue = defaultValue;
    }

    public boolean isArrayData() {
        return arrayData;
    }

    public void setArrayData(boolean arrayData) {
        this.arrayData = arrayData;
    }

    public JSONPath getCompiledPath() {
        return compiledPath;
    }

    public String getArrayPrefix() {
        return arrayPrefix;
    }

    public String getArraySubPath() {
        return arraySubPath;
    }

    public JSONPath getCompiledPrefixPath() {
        return compiledPrefixPath;
    }

    public JSONPath getCompiledSubPath() {
        return compiledSubPath;
    }

    @Override
    public String toString() {
        return "JsonColumnEntry{" +
                "name='" + name + '\'' +
                ", jsonPath='" + jsonPath + '\'' +
                ", value='" + value + '\'' +
                ", type='" + type + '\'' +
                ", arrayData=" + arrayData +
                '}';
    }
}
