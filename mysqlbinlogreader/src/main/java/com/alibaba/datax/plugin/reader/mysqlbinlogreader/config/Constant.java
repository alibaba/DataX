package com.alibaba.datax.plugin.reader.mysqlbinlogreader.config;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/** 默认值、保留列名与内部常量。 */
public final class Constant {

    // 输出开关默认值
    public static final boolean DEFAULT_EMIT_UPDATE_BEFORE = true;
    public static final boolean DEFAULT_EMIT_DELETE = true;
    public static final boolean DEFAULT_STOP_WHEN_CATCH_UP = false;
    public static final int DEFAULT_CONNECT_TIMEOUT_SECONDS = 30;

    /** 时间戳起点定位策略。 */
    public static final String SEEK_MODE_BINARY = "binary";
    public static final String SEEK_MODE_REVERSE = "reverse";
    public static final String DEFAULT_SEEK_MODE = SEEK_MODE_BINARY;
    public static final int DEFAULT_MAX_RETRIES = 3;

    /** binlog 文件头 magic 之后的最小合法位点。 */
    public static final long MIN_BINLOG_POSITION = 4L;

    /** 已提交事务队列默认容量（事务粒度背压）；可由 transactionQueueCapacity 覆盖。 */
    public static final int DEFAULT_TRANSACTION_QUEUE_CAPACITY = 256;

    /** 位点心跳日志周期。 */
    public static final long POSITION_HEARTBEAT_MILLIS = 60_000L;

    /** TaskPluginCollector.collectMessage / JobPluginCollector.getMessage 的通道键。 */
    public static final String MSG_KEY_BINLOG_POSITION = "binlogPosition";

    // __op__ 取值
    public static final String OP_INSERT = "INSERT";
    public static final String OP_UPDATE_BEFORE = "UPDATE_BEFORE";
    public static final String OP_UPDATE_AFTER = "UPDATE_AFTER";
    public static final String OP_DELETE = "DELETE";

    // 元数据保留列
    public static final String META_DB = "__db__";
    public static final String META_TABLE = "__table__";
    public static final String META_OP = "__op__";
    public static final String META_EVENT_TIME = "__event_time__";
    public static final String META_GTID = "__gtid__";
    public static final String META_BINLOG_FILE = "__binlog_file__";
    public static final String META_BINLOG_POS = "__binlog_pos__";
    public static final String META_SERVER_ID = "__server_id__";

    public static final Set<String> META_COLUMNS = Collections.unmodifiableSet(new HashSet<String>(Arrays.asList(
            META_DB, META_TABLE, META_OP, META_EVENT_TIME, META_GTID,
            META_BINLOG_FILE, META_BINLOG_POS, META_SERVER_ID)));

    /** column 投影里的保留字面量（仅用于拒绝配置，不支持通配）。 */
    public static final String COLUMN_STAR = "*";

    private Constant() {
    }
}