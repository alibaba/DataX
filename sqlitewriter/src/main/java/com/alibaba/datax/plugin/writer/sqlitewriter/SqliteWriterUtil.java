package com.alibaba.datax.plugin.writer.sqlitewriter;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.writer.Key;

/**
 * SQLite/DuckDB 这类本地文件库的公共配置处理。
 *
 * <p>框架把 username/password 判为必填且不允许空白（Configuration.getNecessaryValue），
 * 但本地文件库没有鉴权概念；这里在插件入口补占位串，让用户可以不配置这两项。
 * xerial 与 duckdb_jdbc 对任意 user/pass Properties 均正常建连（已实测）。</p>
 */
final class SqliteWriterUtil {

    /** 占位账号：仅为通过框架必填校验，驱动不校验其内容 */
    private static final String ANONYMOUS = "anonymous";

    private SqliteWriterUtil() {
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