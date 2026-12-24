package com.alibaba.datax.plugin.rdbms.reader.util;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.Constant;
import com.alibaba.datax.plugin.rdbms.reader.Key;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.util.RdbmsRangeSplitWrap;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.List;
import java.util.Properties;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Matchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 覆盖 #201：postgresqlreader（及其它非 Oracle 关系型 reader）的 splitPk 支持 timestamp/date 列。
 * <p>
 * 通过 DriverManager 注册一个 stub 驱动，让 {@link DBUtil#getConnection} 返回 mock 连接，
 * 从而在不依赖真实数据库的情况下端到端驱动 {@link SingleTableSplitUtil#splitSingleTable}。
 * 本模块其余用例均直接 mock JDBC，不依赖真实驱动注册，因此 setUp 里清空已注册驱动是安全的。
 */
public class SingleTableSplitUtilTimestampTest {

    private static final String STUB_URL = "jdbc:mysql://datax-stub";
    private static volatile Connection stubConnection;

    /** 只接受 STUB_URL 并返回预设 mock 连接的驱动。 */
    public static class StubDriver implements Driver {
        @Override
        public Connection connect(String url, Properties info) {
            return STUB_URL.equals(url) ? stubConnection : null;
        }

        @Override
        public boolean acceptsURL(String url) {
            return STUB_URL.equals(url);
        }

        @Override
        public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
            return new DriverPropertyInfo[0];
        }

        @Override
        public int getMajorVersion() {
            return 1;
        }

        @Override
        public int getMinorVersion() {
            return 0;
        }

        @Override
        public boolean jdbcCompliant() {
            return false;
        }

        @Override
        public java.util.logging.Logger getParentLogger() {
            return java.util.logging.Logger.getGlobal();
        }
    }

    @Before
    public void setUp() throws Exception {
        SingleTableSplitUtil.DATABASE_TYPE = DataBaseType.MySql;
        Enumeration<Driver> drivers = DriverManager.getDrivers();
        while (drivers.hasMoreElements()) {
            DriverManager.deregisterDriver(drivers.nextElement());
        }
        DriverManager.registerDriver(new StubDriver());
    }

    @After
    public void tearDown() throws Exception {
        DBUtil.releaseRsExecutor();
        Enumeration<Driver> drivers = DriverManager.getDrivers();
        while (drivers.hasMoreElements()) {
            Driver driver = drivers.nextElement();
            if (driver instanceof StubDriver) {
                DriverManager.deregisterDriver(driver);
            }
        }
        stubConnection = null;
    }

    private static Timestamp ts(String value) {
        return Timestamp.valueOf(value);
    }

    /** mock 一条 SELECT MIN(pk),MAX(pk) 查询的连接。 */
    private static Connection mockMinMaxConnection(int sqlType, Object min, Object max,
                                                   boolean readAsTimestamp) throws Exception {
        Connection conn = mock(Connection.class);
        Statement stmt = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        ResultSetMetaData meta = mock(ResultSetMetaData.class);
        when(conn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY))
                .thenReturn(stmt);
        when(stmt.executeQuery(anyString())).thenReturn(rs);
        when(rs.getMetaData()).thenReturn(meta);
        when(meta.getColumnType(1)).thenReturn(sqlType);
        when(meta.getColumnType(2)).thenReturn(sqlType);
        when(rs.next()).thenReturn(true, false);
        if (readAsTimestamp) {
            when(rs.getTimestamp(1)).thenReturn((Timestamp) min);
            when(rs.getTimestamp(2)).thenReturn((Timestamp) max);
        } else {
            when(rs.getString(1)).thenReturn((String) min);
            when(rs.getString(2)).thenReturn((String) max);
        }
        return conn;
    }

    private static Configuration buildConfig(String splitPk) {
        Configuration config = Configuration.from("{}");
        config.set(Key.SPLIT_PK, splitPk);
        config.set(Key.COLUMN, "*");
        config.set(Key.TABLE, "t");
        config.set(Key.JDBC_URL, STUB_URL);
        config.set(Key.USERNAME, "u");
        config.set(Key.PASSWORD, "p");
        config.set(Constant.FETCH_SIZE, 32);
        return config;
    }

    // ---------- splitSingleTable：timestamp / date 新路径 ----------

    @Test
    public void timestampSplitPkProducesContinuousRangesAndNullSlice() throws Exception {
        stubConnection = mockMinMaxConnection(Types.TIMESTAMP,
                ts("2024-01-01 00:00:00"), ts("2024-01-01 00:00:10"), true);
        Configuration config = buildConfig("created_at");

        List<Configuration> slices = SingleTableSplitUtil.splitSingleTable(config, 5);

        assertEquals(Constant.PK_TYPE_TIMESTAMP, config.getString(Constant.PK_TYPE));
        // 5 个区间分片 + 1 个 IS NULL 分片
        assertEquals(6, slices.size());
        assertTrue(slices.get(0).getString(Key.WHERE)
                .contains("'2024-01-01 00:00:00' <= created_at"));
        assertTrue(slices.get(0).getString(Key.WHERE)
                .contains("created_at < '2024-01-01 00:00:02'"));
        // 末段上界闭区间，保留真实 max
        assertTrue(slices.get(4).getString(Key.WHERE)
                .contains("'2024-01-01 00:00:08' <= created_at"));
        assertTrue(slices.get(4).getString(Key.WHERE)
                .contains("created_at <= '2024-01-01 00:00:10'"));
        // 最后一个分片处理 null 值
        assertTrue(slices.get(5).getString(Key.QUERY_SQL).contains("created_at IS NULL"));
    }

    @Test
    public void timestampSubSecondMaxKeptInLastRange() throws Exception {
        stubConnection = mockMinMaxConnection(Types.TIMESTAMP,
                ts("2024-01-01 00:00:00"), ts("2024-01-01 00:00:10.500"), true);

        List<Configuration> slices = SingleTableSplitUtil.splitSingleTable(buildConfig("created_at"), 5);

        // 末段上界必须是真实的 10.5，而不是秒级截断后的 10，否则 (10, 10.5] 的数据会丢失
        assertTrue(slices.get(4).getString(Key.WHERE)
                .contains("created_at <= '2024-01-01 00:00:10.5'"));
    }

    @Test
    public void dateSplitPkSupported() throws Exception {
        stubConnection = mockMinMaxConnection(Types.DATE,
                ts("2024-01-01 00:00:00"), ts("2024-01-11 00:00:00"), true);
        Configuration config = buildConfig("created_date");

        List<Configuration> slices = SingleTableSplitUtil.splitSingleTable(config, 5);

        assertEquals(Constant.PK_TYPE_TIMESTAMP, config.getString(Constant.PK_TYPE));
        assertEquals(6, slices.size());
        assertTrue(slices.get(0).getString(Key.WHERE).contains("'2024-01-01 00:00:00'"));
        assertTrue(slices.get(4).getString(Key.WHERE).contains("'2024-01-11 00:00:00'"));
    }

    // ---------- 旧路径不变 ----------

    @Test
    public void nullMinMaxFallsBackToSingleSlice() throws Exception {
        // 空表：MIN/MAX 均为 null，走不切分的旧路径
        stubConnection = mockMinMaxConnection(Types.TIMESTAMP, null, null, true);

        List<Configuration> slices = SingleTableSplitUtil.splitSingleTable(buildConfig("created_at"), 5);

        assertEquals(1, slices.size());
        String sql = slices.get(0).getString(Key.QUERY_SQL);
        assertFalse(sql.contains("created_at <"));
        assertFalse(sql.contains("IS NULL"));
    }

    @Test
    public void optionalAppendNotNullKeepsNullSlice() throws Exception {
        stubConnection = mockMinMaxConnection(Types.BIGINT, "1", "100", false);
        Statement stmt = stubConnection.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
        Configuration config = buildConfig("id");
        config.set(Key.WHERE, "active = 1 OR active = 2");
        config.set(Key.SPLIT_PK_APPEND_NOT_NULL, false);
        List<Configuration> slices = SingleTableSplitUtil.splitSingleTable(config, 5);
        org.mockito.Mockito.verify(stmt).executeQuery(
                "SELECT MIN(id),MAX(id) FROM t WHERE (active = 1 OR active = 2)");
        assertTrue(slices.get(slices.size() - 1).getString(Key.QUERY_SQL).contains("id IS NULL"));
    }

    @Test
    public void preCheckUsesAppendNotNullSetting() {
        Configuration config = Configuration.from("{\"connection\":[{\"table\":[\"t\"]}]}");
        config.set(Constant.IS_TABLE_MODE, true);
        config.set(Key.COLUMN, "*");
        config.set(Key.SPLIT_PK, "id");
        config.set(Key.WHERE, "active = 1");
        String path = "connection[0]." + Key.SPLIT_PK_SQL + "[0]";
        assertEquals("SELECT MIN(id),MAX(id) FROM t WHERE (active = 1 AND id IS NOT NULL)",
                ReaderSplitUtil.doPreCheckSplit(config).getString(path));
        config.set(Key.SPLIT_PK_APPEND_NOT_NULL, false);
        assertEquals("SELECT MIN(id),MAX(id) FROM t WHERE (active = 1)",
                ReaderSplitUtil.doPreCheckSplit(config).getString(path));
        config.set(Key.WHERE, "");
        assertEquals("SELECT MIN(id),MAX(id) FROM t",
                ReaderSplitUtil.doPreCheckSplit(config).getString(path));
    }

    @Test
    public void longSplitPkUnchanged() throws Exception {
        stubConnection = mockMinMaxConnection(Types.BIGINT, "1", "100", false);
        Configuration config = buildConfig("id");

        List<Configuration> slices = SingleTableSplitUtil.splitSingleTable(config, 5);

        assertEquals(Constant.PK_TYPE_LONG, config.getString(Constant.PK_TYPE));
        assertEquals(6, slices.size());
        assertTrue(slices.get(0).getString(Key.WHERE).contains("1 <= id"));
        assertTrue(slices.get(4).getString(Key.WHERE).contains("id <= 100"));
    }

    @Test
    public void stringSplitPkUnchanged() throws Exception {
        stubConnection = mockMinMaxConnection(Types.VARCHAR, "aa", "zz", false);
        Configuration config = buildConfig("code");

        List<Configuration> slices = SingleTableSplitUtil.splitSingleTable(config, 3);

        assertEquals(Constant.PK_TYPE_STRING, config.getString(Constant.PK_TYPE));
        assertEquals(4, slices.size());
    }

    // ---------- precheck：类型识别 ----------

    @Test
    public void precheckAcceptsTimestampAndDate() throws Exception {
        SingleTableSplitUtil.precheckSplitPk(
                mockMinMaxConnection(Types.TIMESTAMP, ts("2024-01-01 00:00:00"), ts("2024-01-10 00:00:00"), true),
                "SELECT MIN(created_at),MAX(created_at) FROM t", 32, "t", "u");
        SingleTableSplitUtil.precheckSplitPk(
                mockMinMaxConnection(Types.DATE, ts("2024-01-01 00:00:00"), ts("2024-01-10 00:00:00"), true),
                "SELECT MIN(created_date),MAX(created_date) FROM t", 32, "t", "u");
    }

    @Test(expected = DataXException.class)
    public void precheckStillRejectsUnsupportedType() throws Exception {
        SingleTableSplitUtil.precheckSplitPk(
                mockMinMaxConnection(Types.FLOAT, "1.5", "9.5", false),
                "SELECT MIN(score),MAX(score) FROM t", 32, "t", "u");
    }

    // ---------- RdbmsRangeSplitWrap：区间 SQL 不重不漏 ----------

    @Test
    public void wrapTimestampRangesAreContinuousAndLastClosed() {
        List<String> ranges = RdbmsRangeSplitWrap.splitAndWrap(
                ts("2024-01-01 00:00:00"), ts("2024-01-01 00:00:10"), 5,
                "created_at", "'", DataBaseType.PostgreSQL);

        List<String> expected = Arrays.asList(
                " ('2024-01-01 00:00:00' <= created_at AND created_at < '2024-01-01 00:00:02') ",
                " ('2024-01-01 00:00:02' <= created_at AND created_at < '2024-01-01 00:00:04') ",
                " ('2024-01-01 00:00:04' <= created_at AND created_at < '2024-01-01 00:00:06') ",
                " ('2024-01-01 00:00:06' <= created_at AND created_at < '2024-01-01 00:00:08') ",
                " ('2024-01-01 00:00:08' <= created_at AND created_at <= '2024-01-01 00:00:10') ");
        assertEquals(expected, ranges);
    }

    @Test
    public void wrapTimestampSingleIntervalWhenSameBoundary() {
        List<String> ranges = RdbmsRangeSplitWrap.splitAndWrap(
                ts("2024-01-01 00:00:00"), ts("2024-01-01 00:00:00"), 3,
                "created_at", "'", DataBaseType.PostgreSQL);
        assertEquals(1, ranges.size());
        assertTrue(ranges.get(0).contains("created_at <= '2024-01-01 00:00:00'"));
    }

    // ---------- ReaderSplitUtil：无 splitPk 旧路径不变 ----------

    @Test
    public void noSplitPkKeepsSingleChannel() {
        Configuration config = Configuration.from("{\"isTableMode\":true,\"tableNumber\":1,"
                + "\"column\":\"*\",\"splitPk\":\"\","
                + "\"connection\":[{\"jdbcUrl\":\"jdbc:mysql://host:3306/db\",\"table\":[\"t\"]}]}");

        List<Configuration> slices = ReaderSplitUtil.doSplit(config, 4);

        assertEquals(1, slices.size());
        String sql = slices.get(0).getString(Key.QUERY_SQL);
        assertFalse(sql.contains("IS NULL"));
        assertFalse(sql.contains(" <= "));
    }

    @Test
    public void singleChannelAdviceKeepsSingleSliceEvenWithSplitPk() {
        Configuration config = Configuration.from("{\"isTableMode\":true,\"tableNumber\":1,"
                + "\"column\":\"*\",\"splitPk\":\"created_at\","
                + "\"connection\":[{\"jdbcUrl\":\"jdbc:mysql://host:3306/db\",\"table\":[\"t\"]}]}");

        // adviceNumber=1 -> 单表切分份数=1 -> 不触发切分，旧路径
        List<Configuration> slices = ReaderSplitUtil.doSplit(config, 1);

        assertEquals(1, slices.size());
        assertFalse(slices.get(0).getString(Key.QUERY_SQL).contains("IS NULL"));
    }
}