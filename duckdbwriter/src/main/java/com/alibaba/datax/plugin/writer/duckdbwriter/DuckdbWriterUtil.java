package com.alibaba.datax.plugin.writer.duckdbwriter;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.writer.Key;

/**
 * DuckDB 本地文件库的配置处理：无鉴权，username/password 可不配置。
 * 口径与 sqlitewriter 的 SqliteWriterUtil 一致（框架必填校验补占位串）。
 */
final class DuckdbWriterUtil {

    private static final String ANONYMOUS = "anonymous";

    private DuckdbWriterUtil() {
    }

    static void fillAnonymousAuth(Configuration config) {
        if (isBlank(config.getString(Key.USERNAME))) {
            config.set(Key.USERNAME, ANONYMOUS);
        }
        if (isBlank(config.getString(Key.PASSWORD))) {
            config.set(Key.PASSWORD, ANONYMOUS);
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }
}