package com.alibaba.datax.plugin.rdbms.writer;

/**
 * 用于插件解析用户配置时，需要进行标识（MARK）的常量的声明.
 */
public final class Constant {
    public static final int DEFAULT_BATCH_SIZE = 2048;

    public static final int DEFAULT_BATCH_BYTE_SIZE = 32 * 1024 * 1024;

    public static String TABLE_NAME_PLACEHOLDER = "@table";

    public static String CONN_MARK = "connection";

    public static String TABLE_NUMBER_MARK = "tableNumber";

    public static String INSERT_OR_REPLACE_TEMPLATE_MARK = "insertOrReplaceTemplate";

    public static final String OB10_SPLIT_STRING = "||_dsc_ob10_dsc_||";
    public static final String OB10_SPLIT_STRING_PATTERN = "\\|\\|_dsc_ob10_dsc_\\|\\|";

    public static final int DEFAULT_DUMP_RECORD_LIMIT = 10;

    // 批量写入可恢复连接异常的重连重试次数默认值；配置 0 可关闭（回退到原有逐条写入行为）
    public static final int DEFAULT_WRITE_RETRY_TIMES = 3;

    // 重连重试基础间隔默认值（毫秒）
    public static final long DEFAULT_WRITE_RETRY_INTERVAL_MS = 1000L;

    // 重连重试退避等待的上限（毫秒）
    public static final long MAX_WRITE_RETRY_SLEEP_MS = 60 * 1000L;
}
