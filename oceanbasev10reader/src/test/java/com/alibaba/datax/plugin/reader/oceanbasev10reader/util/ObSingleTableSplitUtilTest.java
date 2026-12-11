package com.alibaba.datax.plugin.reader.oceanbasev10reader.util;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.RangeSplitUtil;
import com.alibaba.datax.plugin.rdbms.reader.Constant;
import com.alibaba.datax.plugin.rdbms.reader.Key;
import com.alibaba.datax.plugin.reader.oceanbasev10reader.ext.ObReaderKey;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.sql.*;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.logging.Logger;

import static org.junit.Assert.*;

public class ObSingleTableSplitUtilTest {
    private static final String PARAMS = "__obSplitPkParameters";
    private static final RangeDriver DRIVER = new RangeDriver();

    @BeforeClass
    public static void registerDriver() throws Exception {
        DriverManager.registerDriver(DRIVER);
    }

    @AfterClass
    public static void unregisterDriver() throws Exception {
        DriverManager.deregisterDriver(DRIVER);
    }

    @Test
    public void keepsOriginalBoundaryValuesOutOfSqlAndSurvivesSerialization() {
        Configuration config = config("oracle");
        List<Configuration> slices = split(config, "111WYDAJGD192100000", "215JIEYBGD905500000", Types.VARCHAR, 240);
        String[] bounds = RangeSplitUtil.doAsciiStringSplit("111WYDAJGD192100000", "215JIEYBGD905500000", 240);
        assertTrue(bounds[138].endsWith("\\"));
        assertTrue(bounds[139].contains("{E"));
        assertEquals(241, slices.size());
        for (int i = 0; i < 240; i++) {
            Configuration slice = Configuration.from(slices.get(i).toJSON());
            assertEquals(Arrays.asList(bounds[i], bounds[i + 1]), slice.getList(PARAMS, String.class));
            String range = " (? <= loan_acct_no AND loan_acct_no " + (i == 239 ? "<=" : "<") + " ?) ";
            assertTrue(slice.getString(Key.QUERY_SQL).endsWith(range));
            assertEquals("(enabled = 1 OR enabled = 2) and" + range, slice.getString(Key.WHERE));
            assertFalse(slice.getString(Key.QUERY_SQL).contains(bounds[i]));
        }
        assertNull(slices.get(240).get(PARAMS));
        assertTrue(slices.get(240).getString(Key.WHERE).endsWith("loan_acct_no IS NULL"));
        assertNull(config.get(PARAMS));
    }

    @Test
    public void equalBoundsAreInclusiveAndNullSliceHasNoParameters() {
        String value = "1'\\{E}\u0001";
        List<Configuration> slices = split(config("oracle"), value, value, Types.VARCHAR, 240);
        assertEquals(2, slices.size());
        assertEquals(Arrays.asList(value, value), slices.get(0).getList(PARAMS, String.class));
        assertTrue(slices.get(0).getString(Key.QUERY_SQL).endsWith(" (? <= loan_acct_no AND loan_acct_no <= ?) "));
        assertNull(slices.get(1).get(PARAMS));
    }

    @Test
    public void emptyAndAllNullTablesHaveNoStaleParameters() {
        Configuration config = config("oracle");
        config.set(PARAMS, Arrays.asList("old", "bounds"));
        List<Configuration> slices = split(config, null, null, Types.VARCHAR, 8);
        assertEquals(1, slices.size());
        assertNull(slices.get(0).get(PARAMS));
        assertFalse(slices.get(0).getString(Key.QUERY_SQL).contains("?"));
    }

    @Test
    public void mysqlStringFallbackAndIntegerSplitHaveNoParameters() {
        Configuration mysql = config("mysql");
        mysql.set(PARAMS, Arrays.asList("old", "bounds"));
        List<Configuration> fallback = split(mysql, "a", "z", Types.VARCHAR, 8);
        assertEquals(1, fallback.size());
        assertNull(fallback.get(0).get(PARAMS));
        Configuration numeric = config("oracle");
        numeric.set(PARAMS, Arrays.asList("old", "bounds"));
        for (Configuration slice : split(numeric, "1", "100", Types.NUMERIC, 8)) {
            assertNull(slice.get(PARAMS));
            assertFalse(slice.getString(Key.QUERY_SQL).contains("?"));
        }
    }

    @Test
    public void unsplitAndCustomQueryPathsDiscardPreviousRangeParameters() {
        Configuration config = config("oracle");
        config.set(PARAMS, Arrays.asList("old", "bounds"));
        config.set(Constant.IS_TABLE_MODE, true);
        config.set(Constant.TABLE_NUMBER_MARK, 1);
        config.set("connection[0].jdbcUrl", "jdbc:split-test:memory");
        config.set("connection[0].table", Arrays.asList("fixture"));
        List<Configuration> unsplit = ObReaderSplitUtil.doSplit(Configuration.from(config.toJSON()), 1);
        assertEquals(1, unsplit.size());
        assertNull(unsplit.get(0).get(PARAMS));
        assertFalse(unsplit.get(0).getString(Key.QUERY_SQL).contains("?"));

        config.set(Constant.IS_TABLE_MODE, false);
        config.set("connection[0].querySql", Arrays.asList("select id from fixture"));
        List<Configuration> queries = ObReaderSplitUtil.doSplit(Configuration.from(config.toJSON()), 48);
        assertEquals("select id from fixture", queries.get(0).getString(Key.QUERY_SQL));
        assertNull(queries.get(0).get(PARAMS));
    }

    private static Configuration config(String mode) {
        Configuration config = Configuration.newDefault();
        config.set(Key.JDBC_URL, "jdbc:split-test:memory");
        config.set(Key.USERNAME, "fixture");
        config.set(Key.PASSWORD, "fixture");
        config.set(Key.TABLE, "fixture");
        config.set(Key.COLUMN, "id,loan_acct_no");
        config.set(Key.SPLIT_PK, "loan_acct_no");
        config.set(Key.WHERE, "enabled = 1 OR enabled = 2");
        config.set(Constant.FETCH_SIZE, 1);
        config.set(ObReaderKey.OB_COMPATIBILITY_MODE, mode);
        return config;
    }

    private static List<Configuration> split(Configuration config, String min, String max, int type, int count) {
        DRIVER.min = min;
        DRIVER.max = max;
        DRIVER.type = type;
        return ObSingleTableSplitUtil.splitSingleTable(config, count);
    }

    private static Object defaultValue(Class<?> type) {
        if (type == boolean.class) return false;
        if (type == int.class) return 0;
        return null;
    }

    private static class RangeDriver implements Driver {
        private String min;
        private String max;
        private int type;

        @Override
        public Connection connect(String url, Properties info) {
            if (!acceptsURL(url)) return null;
            return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        if ("createStatement".equals(method.getName())) {
                            return Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Statement.class},
                                    (statement, operation, values) -> {
                                        if ("executeQuery".equals(operation.getName())) {
                                            String value = values[0].toString().toLowerCase().contains("min(") ? min : max;
                                            final boolean[] next = {true};
                                            return Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{ResultSet.class},
                                                    (result, read, indices) -> {
                                                        if ("next".equals(read.getName())) {
                                                            boolean available = next[0];
                                                            next[0] = false;
                                                            return available;
                                                        }
                                                        if ("getString".equals(read.getName())) return value;
                                                        if ("getMetaData".equals(read.getName())) {
                                                            return Proxy.newProxyInstance(getClass().getClassLoader(),
                                                                    new Class<?>[]{ResultSetMetaData.class}, (metadata, property, index) -> {
                                                                        if ("getColumnCount".equals(property.getName())) return 1;
                                                                        if ("getColumnType".equals(property.getName())) return type;
                                                                        return defaultValue(property.getReturnType());
                                                                    });
                                                        }
                                                        return defaultValue(read.getReturnType());
                                                    });
                                        }
                                        return defaultValue(operation.getReturnType());
                                    });
                        }
                        return defaultValue(method.getReturnType());
                    });
        }

        @Override public boolean acceptsURL(String url) { return "jdbc:split-test:memory".equals(url); }
        @Override public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) { return new DriverPropertyInfo[0]; }
        @Override public int getMajorVersion() { return 1; }
        @Override public int getMinorVersion() { return 0; }
        @Override public boolean jdbcCompliant() { return false; }
        @Override public Logger getParentLogger() { return Logger.getGlobal(); }
    }
}
