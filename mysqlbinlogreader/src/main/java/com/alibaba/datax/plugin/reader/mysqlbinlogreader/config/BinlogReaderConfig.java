package com.alibaba.datax.plugin.reader.mysqlbinlogreader.config;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import org.apache.commons.lang3.StringUtils;
import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.CONF_ERROR;

/**
 * 参数解析与纯配置层校验（参数篇 §3 / §7 第 1-2 条）。
 * 产物不可变；涉及建连的校验在 ConnectionValidator。
 *
 * <p>凭据口径（比公共 CredentialUtil 更严）：仅允许 connection 级，
 * 外层出现 username/password 任一键直接报错。
 */
public final class BinlogReaderConfig {

    /** 起点类型。 */
    public enum StartKind { LATEST, TIMESTAMP, FILE_POS, GTID }

    /** column 投影元素。 */
    public static final class ColumnSpec {
        private final String name;
        private final String type;   // null = 按映射表推导
        private final String format; // 仅 date→string 输出用

        ColumnSpec(String name, String type, String format) {
            this.name = name;
            this.type = type;
            this.format = format;
        }

        public String getName() { return name; }
        public String getType() { return type; }
        public String getFormat() { return format; }
        public boolean isMeta() { return Constant.META_COLUMNS.contains(name); }
    }

    /** 单 connection 的解析产物。 */
    public static final class ConnSpec {
        private final int index;
        private final List<String> jdbcUrls;
        private final String username;
        private final String password;
        private final List<Pattern> databasePatterns;
        private final List<Pattern> tablePatterns;
        private final StartKind startKind;
        private final Long startTimestampMillis;
        private final String startBinlogFile;
        private final Long startBinlogPosition;
        private final String startGtidSet;
        private final Long endTimestampMillis;
        private final String endBinlogFile;
        private final Long endBinlogPosition;
        private final String endGtidSet;
        private final Long serverId; // null = 随机（init 探测后生成）
        private final String seekMode; // binary | reverse，仅时间戳起点生效

        ConnSpec(int index, List<String> jdbcUrls, String username, String password,
                 List<Pattern> databasePatterns, List<Pattern> tablePatterns,
                 StartKind startKind, Long startTimestampMillis,
                 String startBinlogFile, Long startBinlogPosition, String startGtidSet,
                 Long endTimestampMillis, String endBinlogFile, Long endBinlogPosition,
                 String endGtidSet, Long serverId, String seekMode) {
            this.index = index;
            this.jdbcUrls = jdbcUrls;
            this.username = username;
            this.password = password;
            this.databasePatterns = databasePatterns;
            this.tablePatterns = tablePatterns;
            this.startKind = startKind;
            this.startTimestampMillis = startTimestampMillis;
            this.startBinlogFile = startBinlogFile;
            this.startBinlogPosition = startBinlogPosition;
            this.startGtidSet = startGtidSet;
            this.endTimestampMillis = endTimestampMillis;
            this.endBinlogFile = endBinlogFile;
            this.endBinlogPosition = endBinlogPosition;
            this.endGtidSet = endGtidSet;
            this.serverId = serverId;
            this.seekMode = seekMode;
        }

        public int getIndex() { return index; }
        public List<String> getJdbcUrls() { return jdbcUrls; }
        public String getUsername() { return username; }
        public String getPassword() { return password; }
        public List<Pattern> getDatabasePatterns() { return databasePatterns; }
        public List<Pattern> getTablePatterns() { return tablePatterns; }
        public StartKind getStartKind() { return startKind; }
        public Long getStartTimestampMillis() { return startTimestampMillis; }
        public String getStartBinlogFile() { return startBinlogFile; }
        public Long getStartBinlogPosition() { return startBinlogPosition; }
        public String getStartGtidSet() { return startGtidSet; }
        public Long getEndTimestampMillis() { return endTimestampMillis; }
        public String getEndBinlogFile() { return endBinlogFile; }
        public Long getEndBinlogPosition() { return endBinlogPosition; }
        public String getEndGtidSet() { return endGtidSet; }
        public Long getServerId() { return serverId; }
        public String getSeekMode() { return seekMode; }

        public boolean hasEnd() {
            return endTimestampMillis != null || endBinlogFile != null || endGtidSet != null;
        }
    }

    private static final Set<String> ROOT_KEYS = new HashSet<String>(Arrays.asList(
            Key.CONNECTION, Key.COLUMN, Key.EMIT_UPDATE_BEFORE, Key.EMIT_DELETE,
            Key.SERVER_ID, Key.STOP_WHEN_CATCH_UP,
            Key.CONNECT_TIMEOUT_SECONDS, Key.MAX_RETRIES, Key.TRANSACTION_QUEUE_CAPACITY));

    private static final Set<String> CONN_KEYS = new HashSet<String>(Arrays.asList(
            Key.JDBC_URL, Key.USERNAME, Key.PASSWORD, Key.DATABASE, Key.TABLE,
            Key.START_TIMESTAMP_MILLIS, Key.START_BINLOG_FILE, Key.START_BINLOG_POSITION, Key.START_GTID_SET,
            Key.END_TIMESTAMP_MILLIS, Key.END_BINLOG_FILE, Key.END_BINLOG_POSITION, Key.END_GTID_SET,
            Key.SERVER_ID, Key.SEEK_MODE));

    private static final Set<String> COLUMN_TYPES = new HashSet<String>(Arrays.asList(
            "string", "long", "double", "boolean", "bytes", "date"));

    private final List<ConnSpec> connections;
    private final List<ColumnSpec> columns;
    private final boolean emitUpdateBefore;
    private final boolean emitDelete;
    private final Long globalServerId;
    private final boolean stopWhenCatchUp;
    private final int connectTimeoutSeconds;
    private final int maxRetries;
    private final int transactionQueueCapacity;

    private BinlogReaderConfig(List<ConnSpec> connections, List<ColumnSpec> columns,
                               boolean emitUpdateBefore, boolean emitDelete, Long globalServerId,
                               boolean stopWhenCatchUp,
                               int connectTimeoutSeconds, int maxRetries, int transactionQueueCapacity) {
        this.connections = connections;
        this.columns = columns;
        this.emitUpdateBefore = emitUpdateBefore;
        this.emitDelete = emitDelete;
        this.globalServerId = globalServerId;
        this.stopWhenCatchUp = stopWhenCatchUp;
        this.connectTimeoutSeconds = connectTimeoutSeconds;
        this.maxRetries = maxRetries;
        this.transactionQueueCapacity = transactionQueueCapacity;
    }

    public List<ConnSpec> getConnections() { return connections; }
    public List<ColumnSpec> getColumns() { return columns; }
    public boolean isEmitUpdateBefore() { return emitUpdateBefore; }
    public boolean isEmitDelete() { return emitDelete; }
    public Long getGlobalServerId() { return globalServerId; }
    public boolean isStopWhenCatchUp() { return stopWhenCatchUp; }
    public int getConnectTimeoutSeconds() { return connectTimeoutSeconds; }
    public int getMaxRetries() { return maxRetries; }
    public int getTransactionQueueCapacity() { return transactionQueueCapacity; }

    // ── 解析入口 ────────────────────────────────────────────────────

    public static BinlogReaderConfig parse(Configuration conf) {
        rejectRootCredentials(conf);
        checkUnknownKeys(conf);

        List<Configuration> conns = conf.getListConfiguration(Key.CONNECTION);
        if (conns == null || conns.isEmpty()) {
            throw confError("connection 是必填参数，且至少配置一个元素（一个 connection 对应一个 MySQL 实例）.");
        }

        List<ConnSpec> specs = new ArrayList<ConnSpec>();
        for (int i = 0; i < conns.size(); i++) {
            specs.add(parseConn(conns.get(i), i));
        }

        List<ColumnSpec> columns = parseColumns(conf);
        boolean emitUpdateBefore = getBool(conf, Key.EMIT_UPDATE_BEFORE, Constant.DEFAULT_EMIT_UPDATE_BEFORE);
        boolean emitDelete = getBool(conf, Key.EMIT_DELETE, Constant.DEFAULT_EMIT_DELETE);
        Long globalServerId = getServerId(conf, Key.SERVER_ID, "parameter 外层");
        boolean stopWhenCatchUp = getBool(conf, Key.STOP_WHEN_CATCH_UP, Constant.DEFAULT_STOP_WHEN_CATCH_UP);
        int connectTimeoutSeconds = getPositiveInt(conf, Key.CONNECT_TIMEOUT_SECONDS,
                Constant.DEFAULT_CONNECT_TIMEOUT_SECONDS);
        int maxRetries = getNonNegativeInt(conf, Key.MAX_RETRIES, Constant.DEFAULT_MAX_RETRIES);
        int transactionQueueCapacity = getPositiveInt(conf, Key.TRANSACTION_QUEUE_CAPACITY,
                Constant.DEFAULT_TRANSACTION_QUEUE_CAPACITY);

        return new BinlogReaderConfig(specs, columns, emitUpdateBefore, emitDelete, globalServerId,
                stopWhenCatchUp, connectTimeoutSeconds, maxRetries, transactionQueueCapacity);
    }

    /** 本插件专属：外层凭据直接报错（新插件无历史包袱，不提供外层形态与回退）。 */
    public static void rejectRootCredentials(Configuration conf) {
        if (conf.get(Key.USERNAME) != null || conf.get(Key.PASSWORD) != null) {
            throw confError("mysqlbinlogreader 仅支持在 connection 内配置 username/password，"
                    + "parameter 外层不允许出现这两个键. 请把账号移入每个 connection 配置单元.");
        }
    }

    private static void checkUnknownKeys(Configuration conf) {
        for (String key : conf.getKeys()) {
            String rootKey = key.split("\\[")[0].split("\\.")[0];
            if (Key.CONNECTION.equals(rootKey)) {
                // connection[i].xxx → 取 xxx
                int dot = key.indexOf('.');
                if (dot >= 0) {
                    String connKey = key.substring(dot + 1).split("\\[")[0].split("\\.")[0];
                    if (!CONN_KEYS.contains(connKey)) {
                        throw confError(String.format("connection 内不支持配置键 [%s]（位置 %s）.", connKey, key));
                    }
                }
            } else if (!ROOT_KEYS.contains(rootKey)) {
                throw confError(String.format("不支持配置键 [%s]. 请检查拼写或移除该键.", rootKey));
            }
        }
    }

    private static ConnSpec parseConn(Configuration conn, int i) {
        String at = String.format("connection[%d]", i);

        List<String> jdbcUrls = conn.getList(Key.JDBC_URL, String.class);
        if (jdbcUrls == null || jdbcUrls.isEmpty()) {
            throw confError(at + ".jdbcUrl 是必填参数，且至少配置一个地址.");
        }
        for (String url : jdbcUrls) {
            if (StringUtils.isBlank(url) || !url.trim().startsWith("jdbc:mysql://")) {
                throw confError(String.format("%s.jdbcUrl 含非法地址 [%s]，要求形如 jdbc:mysql://host:port.", at, url));
            }
        }

        String username = conn.getString(Key.USERNAME);
        String password = conn.getString(Key.PASSWORD);
        if (StringUtils.isBlank(username) || StringUtils.isBlank(password)) {
            throw confError(String.format("%s 内必须成对配置非空白的 username 与 password.", at));
        }

        List<Pattern> dbPatterns = compilePatterns(conn, Key.DATABASE, at);
        List<Pattern> tablePatterns = compilePatterns(conn, Key.TABLE, at);

        // 起点：三选一，缺省 latest
        Long startTs = getLong(conn, Key.START_TIMESTAMP_MILLIS, at);
        String startFile = getString(conn, Key.START_BINLOG_FILE, at);
        Long startPos = getLong(conn, Key.START_BINLOG_POSITION, at);
        String startGtid = getString(conn, Key.START_GTID_SET, at);

        if ((startFile == null) != (startPos == null)) {
            throw confError(String.format("%s 的 startBinlogFile 与 startBinlogPosition 必须成对配置.", at));
        }
        int startKinds = (startTs != null ? 1 : 0) + (startFile != null ? 1 : 0) + (startGtid != null ? 1 : 0);
        if (startKinds > 1) {
            throw confError(String.format("%s 的起点三选一：startTimestampMillis / startBinlogFile+startBinlogPosition / startGtidSet.", at));
        }
        StartKind startKind;
        if (startTs != null) {
            startKind = StartKind.TIMESTAMP;
        } else if (startFile != null) {
            if (startPos < Constant.MIN_BINLOG_POSITION) {
                throw confError(String.format("%s.startBinlogPosition 必须 >= %d.", at, Constant.MIN_BINLOG_POSITION));
            }
            startKind = StartKind.FILE_POS;
        } else if (startGtid != null) {
            startKind = StartKind.GTID;
        } else {
            startKind = StartKind.LATEST;
        }

        // 终点：可缺省；file+pos 成对；多种并存先到先停
        Long endTs = getLong(conn, Key.END_TIMESTAMP_MILLIS, at);
        String endFile = getString(conn, Key.END_BINLOG_FILE, at);
        Long endPos = getLong(conn, Key.END_BINLOG_POSITION, at);
        String endGtid = getString(conn, Key.END_GTID_SET, at);
        if ((endFile == null) != (endPos == null)) {
            throw confError(String.format("%s 的 endBinlogFile 与 endBinlogPosition 必须成对配置.", at));
        }
        if (endPos != null && endPos < Constant.MIN_BINLOG_POSITION) {
            throw confError(String.format("%s.endBinlogPosition 必须 >= %d.", at, Constant.MIN_BINLOG_POSITION));
        }
        if (startTs != null && endTs != null && startTs >= endTs) {
            throw confError(String.format("%s 的 startTimestampMillis 必须小于 endTimestampMillis.", at));
        }
        if (startFile != null && endFile != null && startFile.equals(endFile) && startPos >= endPos) {
            throw confError(String.format("%s 的同文件起点位点必须小于终点位点.", at));
        }

        Long serverId = getServerId(conn, Key.SERVER_ID, at);

        // seekMode：仅时间戳起点的定位策略（binary 默认 / reverse 容忍 index 不一致）
        String seekMode = getString(conn, Key.SEEK_MODE, at);
        if (seekMode == null) {
            seekMode = Constant.DEFAULT_SEEK_MODE;
        } else if (!Constant.SEEK_MODE_BINARY.equals(seekMode) && !Constant.SEEK_MODE_REVERSE.equals(seekMode)) {
            throw confError(String.format("%s.seekMode 只支持 binary / reverse，实际 [%s].", at, seekMode));
        } else if (startKind != StartKind.TIMESTAMP) {
            throw confError(String.format("%s.seekMode 仅在配置 startTimestampMillis 时生效，当前起点不是时间戳.", at));
        }

        return new ConnSpec(i, jdbcUrls, username, password, dbPatterns, tablePatterns,
                startKind, startTs, startFile, startPos, startGtid,
                endTs, endFile, endPos, endGtid, serverId, seekMode);
    }

    private static List<Pattern> compilePatterns(Configuration conn, String key, String at) {
        List<String> raw = conn.getList(key, String.class);
        if (raw == null || raw.isEmpty()) {
            throw confError(String.format("%s.%s 是必填参数，且至少配置一个正则.", at, key));
        }
        List<Pattern> patterns = new ArrayList<Pattern>();
        for (String p : raw) {
            if (StringUtils.isBlank(p)) {
                throw confError(String.format("%s.%s 含空白正则.", at, key));
            }
            if (p.startsWith("*")) {
                throw confError(String.format("%s.%s 的 [%s] 以 * 开头：本参数是 Java 正则（整串匹配），"
                        + "不是通配符；匹配任意前缀请用 \".*\".", at, key, p));
            }
            try {
                patterns.add(Pattern.compile(p));
            } catch (PatternSyntaxException e) {
                throw confError(String.format("%s.%s 的正则 [%s] 无法编译：%s", at, key, p, e.getDescription()));
            }
        }
        return patterns;
    }

    private static List<ColumnSpec> parseColumns(Configuration conf) {
        List<Object> raw = conf.getList(Key.COLUMN);
        if (raw == null || raw.isEmpty()) {
            throw confError("column 是必填参数，且至少配置一列（业务列 / \"*\" / 元数据保留列）.");
        }
        List<ColumnSpec> specs = new ArrayList<ColumnSpec>();
        Set<String> seen = new HashSet<String>();
        for (Object o : raw) {
            ColumnSpec spec;
            if (o instanceof String) {
                String name = ((String) o).trim();
                if (name.isEmpty()) {
                    throw confError("column 含空白列名.");
                }
                if (Constant.COLUMN_STAR.equals(name)) {
                    throw confError("column 不支持 \"*\" 通配：请显式列出业务列与元数据保留列（异构分表下 * 无法确定列序）.");
                }
                spec = new ColumnSpec(name, null, null);
            } else if (o instanceof java.util.Map) {
                Configuration c = Configuration.from(com.alibaba.fastjson2.JSON.toJSONString(o));
                for (String key : c.getKeys()) {
                    if (!Key.COLUMN_NAME.equals(key) && !Key.COLUMN_TYPE.equals(key) && !Key.COLUMN_FORMAT.equals(key)) {
                        throw confError(String.format("column 对象不支持键 [%s]，仅支持 name/type/format.", key));
                    }
                }
                String name = c.getString(Key.COLUMN_NAME);
                if (StringUtils.isBlank(name)) {
                    throw confError("column 对象的 name 必填.");
                }
                String type = c.getString(Key.COLUMN_TYPE);
                if (type != null && !COLUMN_TYPES.contains(type.toLowerCase())) {
                    throw confError(String.format("column 对象 [%s] 的 type [%s] 非法，允许 string/long/double/boolean/bytes/date.", name, type));
                }
                String format = c.getString(Key.COLUMN_FORMAT);
                if (format != null) {
                    try {
                        new java.text.SimpleDateFormat(format);
                    } catch (IllegalArgumentException e) {
                        throw confError(String.format("column 对象 [%s] 的 format [%s] 非法.", name, format));
                    }
                }
                if (Constant.META_COLUMNS.contains(name) && (type != null || format != null)) {
                    throw confError(String.format("元数据保留列 [%s] 的类型固定，不允许指定 type/format.", name));
                }
                if (Constant.COLUMN_STAR.equals(name)) {
                    throw confError("column 不支持 \"*\" 通配：请显式列出业务列与元数据保留列.");
                }
                spec = new ColumnSpec(name.trim(), type == null ? null : type.toLowerCase(), format);
            } else {
                throw confError("column 元素必须是字符串或 {name,type,format} 对象.");
            }
            if (!seen.add(spec.getName())) {
                throw confError(String.format("column 含重复列 [%s].", spec.getName()));
            }
            specs.add(spec);
        }
        return specs;
    }

    // ── 类型化取值（错误统一 CONF_ERROR，带位置） ────────────────────

    private static boolean getBool(Configuration conf, String key, boolean def) {
        Object v = conf.get(key);
        if (v == null) {
            return def;
        }
        if (v instanceof Boolean) {
            return (Boolean) v;
        }
        throw confError(String.format("[%s] 必须是布尔值 true/false.", key));
    }

    private static Long getLong(Configuration conf, String key, String at) {
        Object v = conf.get(key);
        if (v == null) {
            return null;
        }
        if (v instanceof Integer || v instanceof Long) {
            return ((Number) v).longValue();
        }
        throw confError(String.format("%s 的 [%s] 必须是整数.", at, key));
    }

    private static String getString(Configuration conf, String key, String at) {
        Object v = conf.get(key);
        if (v == null) {
            return null;
        }
        if (v instanceof String && StringUtils.isNotBlank((String) v)) {
            return ((String) v).trim();
        }
        throw confError(String.format("%s 的 [%s] 必须是非空字符串.", at, key));
    }

    private static Long getServerId(Configuration conf, String key, String at) {
        Long v = getLong(conf, key, at);
        if (v != null && (v < 1 || v > 4294967295L)) {
            throw confError(String.format("%s 的 serverId 必须在 1..4294967295 范围内.", at));
        }
        return v;
    }

    private static int getPositiveInt(Configuration conf, String key, int def) {
        Object v = conf.get(key);
        if (v == null) {
            return def;
        }
        if ((v instanceof Integer || v instanceof Long) && ((Number) v).longValue() > 0
                && ((Number) v).longValue() <= Integer.MAX_VALUE) {
            return ((Number) v).intValue();
        }
        throw confError(String.format("[%s] 必须是正整数.", key));
    }

    private static int getNonNegativeInt(Configuration conf, String key, int def) {
        Object v = conf.get(key);
        if (v == null) {
            return def;
        }
        if ((v instanceof Integer || v instanceof Long) && ((Number) v).longValue() >= 0
                && ((Number) v).longValue() <= Integer.MAX_VALUE) {
            return ((Number) v).intValue();
        }
        throw confError(String.format("[%s] 必须是非负整数.", key));
    }

    static DataXException confError(String message) {
        return DataXException.asDataXException(CONF_ERROR, message + " 请检查您的配置并作出修改.");
    }
}