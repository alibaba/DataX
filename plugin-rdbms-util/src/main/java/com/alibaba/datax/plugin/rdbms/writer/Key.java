package com.alibaba.datax.plugin.rdbms.writer;

public final class Key {
    public final static String JDBC_URL = "jdbcUrl";

    public final static String USERNAME = "username";

    public final static String PASSWORD = "password";

    public final static String TABLE = "table";

    public final static String COLUMN = "column";

    public final static String ONCONFLICT_COLUMN = "onConflictColumn";

    // 冲突匹配列（oraclewriter merge / sqlserverwriter upsert）；sqlserver 支持二维数组表达多组唯一键
    public final static String UNIQUE_INDEX_COLUMN = "uniqueIndexColumn";

    // 冲突匹配列，多组唯一键形态（sqlserverwriter upsert），二维数组，组间 OR 连接
    public final static String UNIQUE_INDEX_COLUMNS = "uniqueIndexColumns";

    // 冲突命中时更新的列（oraclewriter merge / sqlserverwriter upsert），缺省更新全部非匹配列
    public final static String UPDATE_COLUMN = "updateColumn";

    //可选值为：insert,replace，默认为 insert （mysql 支持，oracle 没用 replace 机制，只能 insert,oracle 可以不暴露这个参数）
    public final static String WRITE_MODE = "writeMode";

    public final static String PRE_SQL = "preSql";

    public final static String POST_SQL = "postSql";

    public final static String TDDL_APP_NAME = "appName";

    //默认值：256
    public final static String BATCH_SIZE = "batchSize";

    //默认值：32m
    public final static String BATCH_BYTE_SIZE = "batchByteSize";

    public final static String EMPTY_AS_NULL = "emptyAsNull";

    public final static String DB_NAME_PATTERN = "dbNamePattern";

    public final static String DB_RULE = "dbRule";

    public final static String TABLE_NAME_PATTERN = "tableNamePattern";

    public final static String TABLE_RULE = "tableRule";

    public final static String DRYRUN = "dryRun";

    //批量写入遇到可恢复连接异常（断开/读超时）时的重连重试次数，默认 3；配置 0 关闭（回退到原有逐条写入行为）
    public final static String WRITE_RETRY_TIMES = "writeRetryTimes";

    //重连重试的基础间隔（毫秒），按指数退避递增，默认 1000
    public final static String WRITE_RETRY_INTERVAL_MS = "writeRetryIntervalMs";
}