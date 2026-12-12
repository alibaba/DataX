package com.alibaba.datax.plugin.reader.mysqlbinlogreader.config;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.util.BinlogPosition;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.CONF_ERROR;
import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.CONNECT_ERROR;
import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.POSITION_ERROR;
import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.SERVER_NOT_READY;

/**
 * 建连侧校验（参数篇 §7 第 3-9 条）与起点解析。
 * 每 connection 用自己的账号；报错只含位置/username/jdbcUrl，不含 password。
 */
public final class ConnectionValidator {

    private static final Logger LOG = LoggerFactory.getLogger(ConnectionValidator.class);
    private static final DataBaseType DB_TYPE = DataBaseType.MySql;

    /** 单实例探测产物。 */
    public static final class Probe {
        public String jdbcUrl;          // 探活选中的地址
        public String host;
        public int port;
        public long serverId;           // 生效 serverId（显式或随机）
        public long instanceServerId;   // 实例自身 @@server_id
        public boolean gtidMode;
        public BinlogPosition latestPosition;  // SHOW MASTER STATUS 固化
        public String earliestBinlogFile;      // SHOW BINARY LOGS 首个
        public List<String> binlogFiles;
        public Map<String, String> variables;
    }

    private ConnectionValidator() {
    }

    /** 全部 connection 的探活+校验+起点固化。返回按 connection 下标对齐的 Probe 列表。 */
    public static List<Probe> validateAll(BinlogReaderConfig config) {
        List<Probe> probes = new ArrayList<Probe>();
        Set<String> triples = new HashSet<String>();
        Set<Long> usedServerIds = new HashSet<Long>();

        for (BinlogReaderConfig.ConnSpec spec : config.getConnections()) {
            Probe probe = probeOne(spec, config);

            // (host, port, serverId) 三元组全局唯一（含候选地址展开）
            for (String url : spec.getJdbcUrls()) {
                String[] hp = parseHostPort(url);
                String triple = hp[0] + ":" + hp[1] + ":" + probe.serverId;
                if (!triples.add(triple)) {
                    throw DataXException.asDataXException(CONF_ERROR, String.format(
                            "connection[%d] 的 (host, port, serverId) = (%s) 与其它 connection 重复. "
                                    + "同一实例不允许配置多条 dump 流，请检查配置.", spec.getIndex(), triple));
                }
            }
            if (probe.serverId == probe.instanceServerId) {
                throw DataXException.asDataXException(CONF_ERROR, String.format(
                        "connection[%d] 的 serverId [%d] 与实例自身 server_id 相同，请改用其它值.",
                        spec.getIndex(), probe.serverId));
            }
            usedServerIds.add(probe.serverId);
            probes.add(probe);
        }
        return probes;
    }

    private static Probe probeOne(BinlogReaderConfig.ConnSpec spec, BinlogReaderConfig config) {
        String at = String.format("connection[%d]", spec.getIndex());
        String jdbcUrl = DBUtil.chooseJdbcUrlWithoutRetry(DB_TYPE, spec.getJdbcUrls(),
                spec.getUsername(), spec.getPassword(), null, false);

        Probe probe = new Probe();
        probe.jdbcUrl = jdbcUrl;
        String[] hp = parseHostPort(jdbcUrl);
        probe.host = hp[0];
        probe.port = Integer.parseInt(hp[1]);

        Connection conn = DBUtil.getConnectionWithoutRetry(DB_TYPE, jdbcUrl, spec.getUsername(), spec.getPassword());
        try {
            probe.variables = showVariables(conn);
            probe.instanceServerId = Long.parseLong(probe.variables.getOrDefault("server_id", "0"));

            // 服务端条件
            requireVar(probe.variables, "log_bin", "ON", at, "实例未开启 binlog（log_bin=OFF）.");
            requireVar(probe.variables, "binlog_format", "ROW", at, "binlog_format 必须为 ROW.");
            String rowImage = probe.variables.getOrDefault("binlog_row_image", "FULL");
            if (!"FULL".equalsIgnoreCase(rowImage)) {
                if (config.isEmitUpdateBefore()) {
                    throw DataXException.asDataXException(SERVER_NOT_READY, String.format(
                            "%s 的 binlog_row_image=%s 且 emitUpdateBefore=true：UPDATE_BEFORE 镜像不完整会误导下游. "
                                    + "请将实例 binlog_row_image 设为 FULL，或配置 emitUpdateBefore=false.", at, rowImage));
                }
                LOG.warn("{} binlog_row_image={}：UPDATE 未变更列、DELETE 非主键列将输出 null.", at, rowImage);
            }
            String rowValueOptions = probe.variables.getOrDefault("binlog_row_value_options", "");
            if (!rowValueOptions.isEmpty()) {
                throw DataXException.asDataXException(SERVER_NOT_READY, String.format(
                        "%s 的 binlog_row_value_options=%s：v1 不支持 JSON 局部更新（PARTIAL_UPDATE_ROWS），请置空该变量.",
                        at, rowValueOptions));
            }
            probe.gtidMode = "ON".equalsIgnoreCase(probe.variables.getOrDefault("gtid_mode", "OFF"))
                    || "ON_PERMISSIVE".equalsIgnoreCase(probe.variables.getOrDefault("gtid_mode", "OFF"));
            boolean needGtid = spec.getStartKind() == BinlogReaderConfig.StartKind.GTID || spec.getEndGtidSet() != null;
            if (needGtid && !"ON".equalsIgnoreCase(probe.variables.getOrDefault("gtid_mode", "OFF"))) {
                throw DataXException.asDataXException(SERVER_NOT_READY, String.format(
                        "%s 配置了 GTID 起点/终点，但实例 gtid_mode=%s（要求 ON）.",
                        at, probe.variables.getOrDefault("gtid_mode", "OFF")));
            }

            // 复制权限
            checkReplicationGrants(conn, at, spec.getUsername());

            // binlog 文件清单与最新位点
            probe.binlogFiles = showBinaryLogs(conn);
            if (probe.binlogFiles.isEmpty()) {
                throw DataXException.asDataXException(SERVER_NOT_READY, at + " SHOW BINARY LOGS 为空.");
            }
            probe.earliestBinlogFile = probe.binlogFiles.get(0);
            probe.latestPosition = showMasterStatus(conn, probe.gtidMode);

            // serverId：显式优先（connection 级 > 全局），否则随机避开
            Long explicit = spec.getServerId() != null ? spec.getServerId() : config.getGlobalServerId();
            if (explicit != null) {
                probe.serverId = explicit;
            } else {
                long candidate;
                do {
                    candidate = ThreadLocalRandom.current().nextLong(1, Integer.MAX_VALUE);
                } while (candidate == probe.instanceServerId);
                probe.serverId = candidate;
            }

            // 起点可达性
            validateStart(spec, probe, conn, at);
        } finally {
            DBUtil.closeDBResources(null, null, conn);
        }
        return probe;
    }

    private static void validateStart(BinlogReaderConfig.ConnSpec spec, Probe probe, Connection conn, String at) {
        switch (spec.getStartKind()) {
            case FILE_POS:
                if (!probe.binlogFiles.contains(spec.getStartBinlogFile())) {
                    throw DataXException.asDataXException(POSITION_ERROR, String.format(
                            "%s 的起点文件 [%s] 已不在实例 binlog 列表（可能已被 purge）. 当前最早可用文件 [%s]，请调整起点.",
                            at, spec.getStartBinlogFile(), probe.earliestBinlogFile));
                }
                break;
            case GTID: {
                String purged = queryString(conn, "SELECT @@GLOBAL.gtid_purged");
                if (purged != null && !purged.trim().isEmpty()) {
                    com.github.shyiko.mysql.binlog.GtidSet purgedSet = new com.github.shyiko.mysql.binlog.GtidSet(purged);
                    com.github.shyiko.mysql.binlog.GtidSet startSet = new com.github.shyiko.mysql.binlog.GtidSet(spec.getStartGtidSet());
                    // 起点集合中任一 GTID 落在 purged 内 → 无法完整续读
                    if (!startSet.isContainedWithin(purgedSet) && overlaps(startSet, purgedSet)) {
                        throw DataXException.asDataXException(POSITION_ERROR, String.format(
                                "%s 的 startGtidSet 与实例 gtid_purged 有交集：部分起点事务已被清理，无法续读.", at));
                    }
                }
                break;
            }
            case TIMESTAMP:
                LOG.info("{} 使用时间戳起点 {}，Task 启动时按 seekMode={} 定位目标 binlog 文件（最早保留 [{}]）.",
                        at, spec.getStartTimestampMillis(), spec.getSeekMode(), probe.earliestBinlogFile);
                break;
            case LATEST:
            default:
                LOG.info("{} 未配置起点，latest 固化为 {}.", at, probe.latestPosition);
                break;
        }
    }

    private static boolean overlaps(com.github.shyiko.mysql.binlog.GtidSet a, com.github.shyiko.mysql.binlog.GtidSet b) {
        for (com.github.shyiko.mysql.binlog.GtidSet.UUIDSet ua : a.getUUIDSets()) {
            com.github.shyiko.mysql.binlog.GtidSet.UUIDSet ub = b.getUUIDSet(ua.getUUID());
            if (ub == null) {
                continue;
            }
            for (com.github.shyiko.mysql.binlog.GtidSet.Interval ia : ua.getIntervals()) {
                for (com.github.shyiko.mysql.binlog.GtidSet.Interval ib : ub.getIntervals()) {
                    if (ia.getStart() <= ib.getEnd() && ib.getStart() <= ia.getEnd()) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static void requireVar(Map<String, String> vars, String name, String expected, String at, String message) {
        String actual = vars.getOrDefault(name, "");
        if (!expected.equalsIgnoreCase(actual)) {
            throw DataXException.asDataXException(SERVER_NOT_READY, String.format(
                    "%s %s（当前 %s=%s）", at, message, name, actual));
        }
    }

    private static void checkReplicationGrants(Connection conn, String at, String username) {
        Statement stmt = null;
        ResultSet rs = null;
        try {
            stmt = conn.createStatement();
            rs = stmt.executeQuery("SHOW GRANTS");
            boolean all = false;
            boolean slave = false;
            boolean client = false;
            while (rs.next()) {
                String grant = rs.getString(1).toUpperCase();
                if (grant.contains("ALL PRIVILEGES ON *.*") || grant.contains("SUPER")) {
                    all = true;
                }
                if (grant.contains("REPLICATION SLAVE")) {
                    slave = true;
                }
                if (grant.contains("REPLICATION CLIENT")) {
                    client = true;
                }
            }
            if (!all && (!slave || !client)) {
                throw DataXException.asDataXException(CONNECT_ERROR, String.format(
                        "%s 的账号 [%s] 缺少 REPLICATION SLAVE / REPLICATION CLIENT 权限.", at, username));
            }
        } catch (java.sql.SQLException e) {
            throw DataXException.asDataXException(CONNECT_ERROR, String.format(
                    "%s 权限探测失败（账号 %s）：%s", at, username, e.getMessage()), e);
        } finally {
            DBUtil.closeDBResources(rs, stmt, null);
        }
    }

    static Map<String, String> showVariables(Connection conn) {
        Map<String, String> vars = new HashMap<String, String>();
        Statement stmt = null;
        ResultSet rs = null;
        try {
            stmt = conn.createStatement();
            rs = stmt.executeQuery("SHOW GLOBAL VARIABLES WHERE Variable_name IN "
                    + "('log_bin','binlog_format','binlog_row_image','binlog_row_value_options',"
                    + "'gtid_mode','server_id','binlog_transaction_compression')");
            while (rs.next()) {
                vars.put(rs.getString(1).toLowerCase(), rs.getString(2));
            }
        } catch (java.sql.SQLException e) {
            throw DataXException.asDataXException(CONNECT_ERROR, "SHOW GLOBAL VARIABLES 失败：" + e.getMessage(), e);
        } finally {
            DBUtil.closeDBResources(rs, stmt, null);
        }
        return vars;
    }

    static List<String> showBinaryLogs(Connection conn) {
        List<String> files = new ArrayList<String>();
        Statement stmt = null;
        ResultSet rs = null;
        try {
            stmt = conn.createStatement();
            rs = stmt.executeQuery("SHOW BINARY LOGS");
            while (rs.next()) {
                files.add(rs.getString(1));
            }
        } catch (java.sql.SQLException e) {
            throw DataXException.asDataXException(CONNECT_ERROR, "SHOW BINARY LOGS 失败（需 REPLICATION CLIENT）：" + e.getMessage(), e);
        } finally {
            DBUtil.closeDBResources(rs, stmt, null);
        }
        return files;
    }

    static BinlogPosition showMasterStatus(Connection conn, boolean gtidMode) {
        Statement stmt = null;
        ResultSet rs = null;
        try {
            stmt = conn.createStatement();
            rs = stmt.executeQuery("SHOW MASTER STATUS");
            if (rs.next()) {
                String file = rs.getString(1);
                long pos = rs.getLong(2);
                String gtid = "";
                if (gtidMode) {
                    try {
                        gtid = rs.getString("Executed_Gtid_Set");
                    } catch (java.sql.SQLException ignore) {
                        // 列不存在（未开 gtid）
                    }
                }
                return new BinlogPosition(file, pos, gtid == null ? "" : gtid, System.currentTimeMillis());
            }
            throw DataXException.asDataXException(SERVER_NOT_READY, "SHOW MASTER STATUS 无结果（log_bin 未开启？）.");
        } catch (java.sql.SQLException e) {
            throw DataXException.asDataXException(CONNECT_ERROR, "SHOW MASTER STATUS 失败：" + e.getMessage(), e);
        } finally {
            DBUtil.closeDBResources(rs, stmt, null);
        }
    }

    static String queryString(Connection conn, String sql) {
        Statement stmt = null;
        ResultSet rs = null;
        try {
            stmt = conn.createStatement();
            rs = stmt.executeQuery(sql);
            return rs.next() ? rs.getString(1) : null;
        } catch (java.sql.SQLException e) {
            throw DataXException.asDataXException(CONNECT_ERROR, sql + " 失败：" + e.getMessage(), e);
        } finally {
            DBUtil.closeDBResources(rs, stmt, null);
        }
    }

    /** jdbc:mysql://host:port[/db][?...] → [host, port]；缺省 3306。 */
    static String[] parseHostPort(String jdbcUrl) {
        String prefix = "jdbc:mysql://";
        int start = jdbcUrl.indexOf(prefix) + prefix.length();
        String rest = jdbcUrl.substring(start);
        int cut = rest.length();
        for (char c : new char[]{'/', '?'}) {
            int idx = rest.indexOf(c);
            if (idx >= 0 && idx < cut) {
                cut = idx;
            }
        }
        String hostPort = rest.substring(0, cut);
        int colon = hostPort.lastIndexOf(':');
        if (colon > 0) {
            return new String[]{hostPort.substring(0, colon).toLowerCase(), hostPort.substring(colon + 1)};
        }
        return new String[]{hostPort.toLowerCase(), "3306"};
    }
}