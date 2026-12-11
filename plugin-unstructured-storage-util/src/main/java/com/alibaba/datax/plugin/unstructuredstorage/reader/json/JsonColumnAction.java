package com.alibaba.datax.plugin.unstructuredstorage.reader.json;

/**
 * JSON 列空值/无效值处理策略枚举
 */
public enum JsonColumnAction {

    /**
     * 作为 NULL 值传递
     */
    AS_NULL,

    /**
     * 使用配置的 defaultValue
     */
    DEFAULT_VALUE,

    /**
     * 作为脏数据收集
     */
    DIRTY_DATA,

    /**
     * 跳过该列，不输出
     */
    SKIP
}
