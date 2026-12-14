package com.alibaba.datax.plugin.reader.mysqlbinlogreader.config;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.BinlogReaderConfig;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 参数面校验（参数篇 §3/§7 第 1-2 条）逐条正/反例。 */
public class BinlogReaderConfigTest {

    private static Map<String, Object> conn() {
        Map<String, Object> c = new LinkedHashMap<String, Object>();
        c.put("jdbcUrl", Arrays.asList("jdbc:mysql://127.0.0.1:3306"));
        c.put("username", "u1");
        c.put("password", "p1");
        c.put("database", Arrays.asList("shop"));
        c.put("table", Arrays.asList("t1"));
        return c;
    }

    private static Configuration config(Map<String, Object>... conns) {
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("column", Arrays.asList("__op__", "id"));
        root.put("connection", new ArrayList<Map<String, Object>>(Arrays.asList(conns)));
        return Configuration.from(root);
    }

    private static String messageOf(Runnable r) {
        DataXException e = assertThrows(DataXException.class, r::run);
        return e.getMessage();
    }

    // ── 合法形态 ──────────────────────────────────────────────

    @Test
    public void minimalValid() {
        BinlogReaderConfig c = BinlogReaderConfig.parse(config(conn()));
        assertEquals(1, c.getConnections().size());
        assertEquals(BinlogReaderConfig.StartKind.LATEST, c.getConnections().get(0).getStartKind());
        assertFalse(c.getConnections().get(0).hasEnd());
        assertTrue(c.isEmitUpdateBefore());
        assertTrue(c.isEmitDelete());
        assertFalse(c.isStopWhenCatchUp());
        assertEquals(30, c.getConnectTimeoutSeconds());
        assertEquals(3, c.getMaxRetries());
        assertEquals(256, c.getTransactionQueueCapacity());
        assertNull(c.getGlobalServerId());
    }

    @Test
    public void filePosStartAndTsEnd() {
        Map<String, Object> c = conn();
        c.put("startBinlogFile", "mysql-bin.000123");
        c.put("startBinlogPosition", 456789);
        c.put("endTimestampMillis", 1765382400000L);
        BinlogReaderConfig parsed = BinlogReaderConfig.parse(config(c));
        assertEquals(BinlogReaderConfig.StartKind.FILE_POS, parsed.getConnections().get(0).getStartKind());
        assertEquals(1765382400000L, parsed.getConnections().get(0).getEndTimestampMillis().longValue());
    }

    @Test
    public void gtidStart() {
        Map<String, Object> c = conn();
        c.put("startGtidSet", "uuid:1-100");
        BinlogReaderConfig parsed = BinlogReaderConfig.parse(config(c));
        assertEquals(BinlogReaderConfig.StartKind.GTID, parsed.getConnections().get(0).getStartKind());
    }

    @Test
    public void timestampStart() {
        Map<String, Object> c = conn();
        c.put("startTimestampMillis", 1765296000000L);
        BinlogReaderConfig parsed = BinlogReaderConfig.parse(config(c));
        assertEquals(BinlogReaderConfig.StartKind.TIMESTAMP, parsed.getConnections().get(0).getStartKind());
    }

    @Test
    public void multipleConnectionsAndOverrides() {
        Map<String, Object> c2 = conn();
        c2.put("jdbcUrl", Arrays.asList("jdbc:mysql://10.0.0.2:3307"));
        c2.put("serverId", 777L);
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("column", Arrays.asList("id", "name"));
        root.put("connection", Arrays.asList(conn(), c2));
        root.put("serverId", 666);
        root.put("emitUpdateBefore", false);
        root.put("emitDelete", false);
        root.put("stopWhenCatchUp", true);
        root.put("maxRetries", 0);
        root.put("transactionQueueCapacity", 32);
        BinlogReaderConfig parsed = BinlogReaderConfig.parse(Configuration.from(root));
        assertEquals(2, parsed.getConnections().size());
        assertEquals(Long.valueOf(777), parsed.getConnections().get(1).getServerId());
        assertEquals(Long.valueOf(666), parsed.getGlobalServerId());
        assertFalse(parsed.isEmitUpdateBefore());
        assertFalse(parsed.isEmitDelete());
        assertTrue(parsed.isStopWhenCatchUp());
        assertEquals(0, parsed.getMaxRetries());
        assertEquals(32, parsed.getTransactionQueueCapacity());
    }

    @Test
    public void transactionQueueCapacityMustBePositive() {
        Configuration conf = config(conn());
        conf.set("transactionQueueCapacity", 0);
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(conf)).contains("正整数"));
    }

    @Test
    public void columnObjectForm() {
        Map<String, Object> col = new LinkedHashMap<String, Object>();
        col.put("name", "gmt_create");
        col.put("type", "string");
        col.put("format", "yyyy-MM-dd HH:mm:ss");
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("column", Arrays.asList("__db__", col, "id"));
        root.put("connection", Arrays.asList(conn()));
        BinlogReaderConfig parsed = BinlogReaderConfig.parse(Configuration.from(root));
        assertEquals(3, parsed.getColumns().size());
        assertEquals("string", parsed.getColumns().get(1).getType());
        assertTrue(parsed.getColumns().get(0).isMeta());
        assertEquals("id", parsed.getColumns().get(2).getName());
    }

    @Test
    public void starWildcardRejected() {
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("column", Arrays.asList("__op__", "*"));
        root.put("connection", Arrays.asList(conn()));
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(Configuration.from(root))).contains("不支持"));
    }

    @Test
    public void starObjectFormRejected() {
        Map<String, Object> col = new LinkedHashMap<String, Object>();
        col.put("name", "*");
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("column", Arrays.asList(col));
        root.put("connection", Arrays.asList(conn()));
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(Configuration.from(root))).contains("不支持"));
    }

    // ── 凭据（更严口径） ──────────────────────────────────────

    @Test
    public void rootCredentialsRejected() {
        Configuration conf = config(conn());
        conf.set("username", "rootuser");
        conf.set("password", "rootpass");
        String msg = messageOf(() -> BinlogReaderConfig.parse(conf));
        assertTrue(msg.contains("connection 内"), msg);
        assertFalse(msg.contains("rootpass"), "报错不得含密码");
    }

    @Test
    public void rootUsernameAloneRejected() {
        Configuration conf = config(conn());
        conf.set("username", "rootuser");
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(conf)).contains("connection 内"));
    }

    @Test
    public void connMissingPasswordRejected() {
        Map<String, Object> c = conn();
        c.remove("password");
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("connection[0]"));
    }

    @Test
    public void connBlankPasswordRejected() {
        Map<String, Object> c = conn();
        c.put("password", "  ");
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("connection[0]"));
    }

    // ── 起点/终点互斥与成对 ────────────────────────────────────

    @Test
    public void startKindsMutuallyExclusive() {
        Map<String, Object> c = conn();
        c.put("startTimestampMillis", 1L);
        c.put("startGtidSet", "uuid:1-2");
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("三选一"));
    }

    @Test
    public void startFileWithoutPositionRejected() {
        Map<String, Object> c = conn();
        c.put("startBinlogFile", "mysql-bin.000001");
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("成对"));
    }

    @Test
    public void endPositionWithoutFileRejected() {
        Map<String, Object> c = conn();
        c.put("endBinlogPosition", 100);
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("成对"));
    }

    @Test
    public void startPositionBelow4Rejected() {
        Map<String, Object> c = conn();
        c.put("startBinlogFile", "mysql-bin.000001");
        c.put("startBinlogPosition", 3);
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains(">= 4"));
    }

    @Test
    public void startTsNotBeforeEndTsRejected() {
        Map<String, Object> c = conn();
        c.put("startTimestampMillis", 200L);
        c.put("endTimestampMillis", 100L);
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("小于"));
    }

    @Test
    public void sameFileStartNotBeforeEndRejected() {
        Map<String, Object> c = conn();
        c.put("startBinlogFile", "mysql-bin.000001");
        c.put("startBinlogPosition", 100);
        c.put("endBinlogFile", "mysql-bin.000001");
        c.put("endBinlogPosition", 100);
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("小于"));
    }

    // ── 正则 ──────────────────────────────────────────────────

    @Test
    public void invalidRegexRejected() {
        Map<String, Object> c = conn();
        c.put("table", Arrays.asList("[unclosed"));
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("无法编译"));
    }

    @Test
    public void leadingStarHinted() {
        Map<String, Object> c = conn();
        c.put("database", Arrays.asList("*shop"));
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("正则"));
    }

    @Test
    public void emptyRegexListRejected() {
        Map<String, Object> c = conn();
        c.put("database", new ArrayList<String>());
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("必填"));
    }

    // ── 未知键/类型 ────────────────────────────────────────────

    @Test
    public void unknownRootKeyRejected() {
        Configuration conf = config(conn());
        conf.set("emitDdl", true);
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(conf)).contains("emitDdl"));
    }

    @Test
    public void unknownConnKeyRejected() {
        Map<String, Object> c = conn();
        c.put("where", "id>0");
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("where"));
    }

    @Test
    public void stringBoolRejected() {
        Configuration conf = config(conn());
        conf.set("emitUpdateBefore", "true");
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(conf)).contains("布尔"));
    }

    @Test
    public void serverIdOutOfRangeRejected() {
        Configuration conf = config(conn());
        conf.set("serverId", 4294967296L);
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(conf)).contains("4294967295"));
    }

    @Test
    public void seekModeDefaultBinaryWithTimestamp() {
        Map<String, Object> c = conn();
        c.put("startTimestampMillis", 100L);
        BinlogReaderConfig parsed = BinlogReaderConfig.parse(config(c));
        assertEquals("binary", parsed.getConnections().get(0).getSeekMode());
    }

    @Test
    public void seekModeReverseParsed() {
        Map<String, Object> c = conn();
        c.put("startTimestampMillis", 100L);
        c.put("seekMode", "reverse");
        BinlogReaderConfig parsed = BinlogReaderConfig.parse(config(c));
        assertEquals("reverse", parsed.getConnections().get(0).getSeekMode());
    }

    @Test
    public void seekModeInvalidValueRejected() {
        Map<String, Object> c = conn();
        c.put("startTimestampMillis", 100L);
        c.put("seekMode", "linear");
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("binary / reverse"));
    }

    @Test
    public void seekModeWithoutTimestampStartRejected() {
        Map<String, Object> c = conn();
        c.put("seekMode", "reverse"); // 缺省 latest 起点，seekMode 是死键
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("startTimestampMillis"));
    }

    @Test
    public void removedKeysRejected() {
        // timeZone/dryRun 已移除：配置即报未知键
        Configuration conf = config(conn());
        conf.set("timeZone", "Asia/Shanghai");
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(conf)).contains("timeZone"));
        Configuration conf2 = config(conn());
        conf2.set("dryRun", true);
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(conf2)).contains("dryRun"));
    }

    @Test
    public void duplicateColumnRejected() {
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("column", Arrays.asList("id", "id"));
        root.put("connection", Arrays.asList(conn()));
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(Configuration.from(root))).contains("重复"));
    }

    @Test
    public void metaColumnWithTypeRejected() {
        Map<String, Object> col = new LinkedHashMap<String, Object>();
        col.put("name", "__op__");
        col.put("type", "long");
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("column", Arrays.asList(col));
        root.put("connection", Arrays.asList(conn()));
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(Configuration.from(root))).contains("类型固定"));
    }

    @Test
    public void missingConnectionRejected() {
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("column", Arrays.asList("id"));
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(Configuration.from(root))).contains("connection"));
    }

    @Test
    public void badJdbcUrlRejected() {
        Map<String, Object> c = conn();
        c.put("jdbcUrl", Arrays.asList("jdbc:postgresql://h:5432"));
        assertTrue(messageOf(() -> BinlogReaderConfig.parse(config(c))).contains("jdbc:mysql://"));
    }
}