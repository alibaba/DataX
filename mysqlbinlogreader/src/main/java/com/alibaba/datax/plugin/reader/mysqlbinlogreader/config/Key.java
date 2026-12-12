package com.alibaba.datax.plugin.reader.mysqlbinlogreader.config;

/**
 * 配置键。命名遵循 dataxPluginDev.md 的驼峰/正交/富类型原则。
 * 凭据仅允许 connection 级（外层出现 username/password 直接报错），
 * 见 design/mysqlbinlogreader-parameter-20261212.md §3.1。
 */
public final class Key {

    // 连接组（connection 级）
    public static final String CONNECTION = "connection";
    public static final String JDBC_URL = "jdbcUrl";
    public static final String USERNAME = "username";
    public static final String PASSWORD = "password";
    public static final String DATABASE = "database";
    public static final String TABLE = "table";

    // 起点组（connection 级，三选一，缺省 latest）
    public static final String START_TIMESTAMP_MILLIS = "startTimestampMillis";
    public static final String START_BINLOG_FILE = "startBinlogFile";
    public static final String START_BINLOG_POSITION = "startBinlogPosition";
    public static final String START_GTID_SET = "startGtidSet";
    public static final String SEEK_MODE = "seekMode";

    // 停止组（connection 级，可缺省 = 不设终点）
    public static final String END_TIMESTAMP_MILLIS = "endTimestampMillis";
    public static final String END_BINLOG_FILE = "endBinlogFile";
    public static final String END_BINLOG_POSITION = "endBinlogPosition";
    public static final String END_GTID_SET = "endGtidSet";

    // 输出组
    public static final String COLUMN = "column";
    public static final String EMIT_UPDATE_BEFORE = "emitUpdateBefore";
    public static final String EMIT_DELETE = "emitDelete";

    // 运行组
    public static final String SERVER_ID = "serverId";
    public static final String STOP_WHEN_CATCH_UP = "stopWhenCatchUp";
    public static final String CONNECT_TIMEOUT_SECONDS = "connectTimeoutSeconds";
    public static final String MAX_RETRIES = "maxRetries";
    public static final String TRANSACTION_QUEUE_CAPACITY = "transactionQueueCapacity";

    // column 对象元素
    public static final String COLUMN_NAME = "name";
    public static final String COLUMN_TYPE = "type";
    public static final String COLUMN_FORMAT = "format";

    private Key() {
    }
}