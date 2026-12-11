package com.alibaba.datax.plugin.reader.oceanbasev10reader.util;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.statistics.PerfTrace;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.Constant;
import com.alibaba.datax.plugin.rdbms.reader.Key;
import com.alibaba.datax.plugin.reader.oceanbasev10reader.Config;
import com.alibaba.datax.plugin.reader.oceanbasev10reader.ext.ObReaderKey;
import com.alibaba.datax.plugin.reader.oceanbasev10reader.ext.ReaderTask;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.FileInputStream;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.Assert.*;
import static org.junit.Assume.assumeTrue;

/**
 * Opt-in Oracle integration test. DATAX_OB_TEST_CONFIG names a private properties
 * file containing url, user and password. Only uniquely named test tables are used.
 */
public class ObStringSplitDatabaseTest {
    private static final Properties CONNECTION = new Properties();
    private static final String PREFIX = "DX_SP_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    private static final String SOURCE = PREFIX + "_P";
    private static final String NO_PK = PREFIX + "_N";
    private static final String EDGE = PREFIX + "_E";
    private static final List<String> CREATED = new ArrayList<String>();

    @BeforeClass
    public static void createFixture() throws Exception {
        String configFile = System.getenv("DATAX_OB_TEST_CONFIG");
        assumeTrue("Set DATAX_OB_TEST_CONFIG to run against an Oracle test tenant", configFile != null);
        try (FileInputStream in = new FileInputStream(configFile)) {
            CONNECTION.load(in);
        }
        Class.forName("com.alipay.oceanbase.jdbc.Driver");
        ObReaderUtils.compatibleMode = ObReaderUtils.OB_COMPATIBLE_MODE_ORACLE;
        PerfTrace.getInstance(false, 0, 0, false);
        try (Connection conn = connect(); Statement stmt = conn.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SHOW VARIABLES LIKE 'ob_compatibility_mode'")) {
                assertTrue(rs.next());
                assertEquals("ORACLE", rs.getString(2).toUpperCase());
            }
            stmt.execute("CREATE TABLE " + SOURCE + " (id NUMBER(10), part_id NUMBER(10), "
                    + "loan_acct_no VARCHAR2(128), payload VARCHAR2(128), enabled NUMBER(1), "
                    + "PRIMARY KEY(id, part_id))");
            CREATED.add(SOURCE);
            conn.setAutoCommit(false);
            stmt.executeUpdate("INSERT INTO " + SOURCE
                    + " SELECT FLOOR((level-1)/3),MOD(level-1,3),'1MIDPOINT0000000000',"
                    + "'payload-' || TO_CHAR(level-1),1 FROM DUAL CONNECT BY level <= 10005");
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + SOURCE + " VALUES (?, ?, ?, ?, ?)")) {
                addRow(ps, 10005, "111WYDAJGD192100000", 1);
                addRow(ps, 10006, "215JIEYBGD905500000", 2);
                addRow(ps, 10007, null, 1);
                addRow(ps, 10008, "1MIDPOINT0000000000", 0);
                String[] boundaries = com.alibaba.datax.common.util.RangeSplitUtil.doAsciiStringSplit(
                        "111WYDAJGD192100000", "215JIEYBGD905500000", 240);
                addRow(ps, 10009, boundaries[138], 1);
                addRow(ps, 10010, boundaries[139], 1);
                addRow(ps, 10011, "1QUOTE'\\{}", 1);
                ps.executeBatch();
            }
            conn.commit();
            conn.setAutoCommit(true);
            stmt.execute("CREATE TABLE " + NO_PK + " AS SELECT * FROM " + SOURCE + " WHERE id >= 10005");
            CREATED.add(NO_PK);
            stmt.execute("CREATE TABLE " + EDGE + " AS SELECT * FROM " + SOURCE + " WHERE 1=0");
            CREATED.add(EDGE);
        }
    }

    private static void addRow(PreparedStatement ps, int id, String key, int enabled) throws Exception {
        ps.setInt(1, id);
        ps.setInt(2, id % 3);
        ps.setString(3, key);
        ps.setString(4, "payload-'\\{}-" + id);
        ps.setInt(5, enabled);
        ps.addBatch();
    }

    private static Connection connect() throws Exception {
        return DriverManager.getConnection(CONNECTION.getProperty("url"), CONNECTION);
    }

    @AfterClass
    public static void cleanFixture() throws Exception {
        if (!CREATED.isEmpty()) {
            try (Connection conn = connect(); Statement stmt = conn.createStatement()) {
                for (String table : CREATED) {
                    stmt.execute("DROP TABLE " + table + " PURGE");
                }
            }
        }
    }

    @Test
    public void readsAllSlicesWithCompositePrimaryKeyAndMultiplePages() throws Exception {
        assertReadsExactlyOnce(SOURCE, true, 240);
    }

    @Test
    public void readsAllSlicesWithoutPrimaryKey() throws Exception {
        assertReadsExactlyOnce(NO_PK, true, 240);
    }

    @Test
    public void readsQuerySqlPath() throws Exception {
        assertReadsExactlyOnce(NO_PK, false, 240);
    }

    @Test
    public void handlesEmptyAllNullAndEqualBounds() throws Exception {
        assertReadsExactlyOnce(EDGE, true, 8);
        try (Connection conn = connect(); PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO " + EDGE + " VALUES (?, ?, ?, ?, ?)")) {
            addRow(ps, 1, null, 1);
            ps.executeBatch();
            assertReadsExactlyOnce(EDGE, true, 8);
            addRow(ps, 2, "1'\\{E}", 1);
            addRow(ps, 3, "1'\\{E}", 2);
            ps.executeBatch();
            assertReadsExactlyOnce(EDGE, true, 8);
        }
    }

    private static Configuration config(String table, boolean tableMode) {
        Configuration config = Configuration.newDefault();
        config.set(Key.JDBC_URL, CONNECTION.getProperty("url"));
        config.set(Key.USERNAME, CONNECTION.getProperty("user"));
        config.set(Key.PASSWORD, CONNECTION.getProperty("password"));
        config.set(Key.TABLE, table);
        config.set(Key.COLUMN, "id,part_id,loan_acct_no,payload,enabled");
        config.set(Key.COLUMN_LIST, Arrays.asList("id", "part_id", "loan_acct_no", "payload", "enabled"));
        config.set(Key.SPLIT_PK, "loan_acct_no");
        config.set(Key.WHERE, "enabled = 1 OR enabled = 2");
        config.set(Constant.FETCH_SIZE, Integer.MIN_VALUE);
        config.set(Constant.IS_TABLE_MODE, tableMode);
        config.set(ObReaderKey.OB_COMPATIBILITY_MODE, "oracle");
        config.set(Key.WEAK_READ, false);
        config.set(Key.REUSE_CONN, true);
        config.set(Config.RETRY_LIMIT, 1);
        config.set(Config.READ_BATCH_SIZE, 10000);
        return config;
    }

    private static void assertReadsExactlyOnce(String table, boolean tableMode, int splitCount) throws Exception {
        final Map<String, String> expected = new HashMap<String, String>();
        try (Connection conn = connect(); Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(
                "SELECT id,part_id,payload FROM " + table + " WHERE enabled = 1 OR enabled = 2")) {
            while (rs.next()) {
                expected.put(rs.getInt(1) + ":" + rs.getInt(2), rs.getString(3));
            }
        }
        List<Configuration> slices = ObSingleTableSplitUtil.splitSingleTable(config(table, tableMode), splitCount);
        if (!expected.isEmpty() && !table.equals(EDGE)) {
            assertEquals(splitCount + 1, slices.size());
        }
        // Execute every range on one connection, including empty ranges. Run the
        // complete Reader lifecycle for populated ranges and one empty range so
        // metadata discovery does not need hundreds of identical connections.
        List<Configuration> populated = new ArrayList<Configuration>();
        Configuration empty = null;
        Map<String, String> queried = new HashMap<String, String>();
        try (Connection conn = connect()) {
            for (Configuration slice : slices) {
                int count = 0;
                try (PreparedStatement ps = conn.prepareStatement(slice.getString(Key.QUERY_SQL))) {
                    List<String> parameters = slice.getList(ObReaderKey.SPLIT_PK_PARAMETERS, String.class);
                    if (parameters != null) {
                        for (int i = 0; i < parameters.size(); i++) {
                            ps.setString(i + 1, parameters.get(i));
                        }
                    }
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) {
                            String id = rs.getInt(1) + ":" + rs.getInt(2);
                            assertNull("Overlapping ranges: " + id, queried.put(id, rs.getString(4)));
                            count++;
                        }
                    }
                }
                if (count > 0) {
                    populated.add(slice);
                } else {
                    empty = slice;
                }
            }
        }
        assertRows(expected, queried);
        if (empty != null) {
            populated.add(empty);
        }
        final Map<String, String> actual = new ConcurrentHashMap<String, String>();
        ExecutorService executor = Executors.newFixedThreadPool(8);
        List<Future<Void>> results = new ArrayList<Future<Void>>();
        try {
            int taskId = 0;
            for (Configuration slice : populated) {
                final Configuration serializedSlice = Configuration.from(slice.toJSON());
                final int id = taskId++;
                results.add(executor.submit(new Callable<Void>() {
                    @Override
                    public Void call() {
                        ReaderTask task = new ReaderTask(0, id);
                        task.init(serializedSlice);
                        task.startRead(serializedSlice, new RecordSender() {
                            @Override
                            public Record createRecord() {
                                final List<com.alibaba.datax.common.element.Column> columns =
                                        new ArrayList<com.alibaba.datax.common.element.Column>();
                                return (Record) Proxy.newProxyInstance(Record.class.getClassLoader(),
                                        new Class<?>[]{Record.class}, (proxy, method, args) -> {
                                            if ("addColumn".equals(method.getName())) {
                                                columns.add((com.alibaba.datax.common.element.Column) args[0]);
                                            } else if ("getColumn".equals(method.getName())) {
                                                return columns.get((Integer) args[0]);
                                            } else if ("getColumnNumber".equals(method.getName())) {
                                                return columns.size();
                                            } else if (method.getReturnType() == int.class) {
                                                return 0;
                                            }
                                            return null;
                                        });
                            }

                            @Override
                            public void sendToWriter(Record record) {
                                String id = record.getColumn(0).asLong() + ":" + record.getColumn(1).asLong();
                                assertNull("Row appeared in more than one slice: " + id,
                                        actual.put(id, record.getColumn(3).asString()));
                            }

                            @Override public void flush() { }
                            @Override public void terminate() { }
                            @Override public void shutdown() { }
                        }, null, Integer.MIN_VALUE);
                        return null;
                    }
                }));
            }
            for (Future<Void> result : results) {
                result.get();
            }
        } finally {
            executor.shutdownNow();
            if (!executor.awaitTermination(60, java.util.concurrent.TimeUnit.SECONDS)) {
                throw new AssertionError("Reader tasks did not terminate");
            }
        }
        assertRows(expected, actual);
        System.out.println("Verified " + expected.size() + " rows across " + slices.size()
                + " slices; Reader lifecycle exercised for " + populated.size() + " slices; tableMode=" + tableMode);
    }

    private static void assertRows(Map<String, String> expected, Map<String, String> actual) {
        assertEquals("Row count changed", expected.size(), actual.size());
        for (Map.Entry<String, String> row : expected.entrySet()) {
            assertEquals("Row missing or payload changed: " + row.getKey(), row.getValue(), actual.get(row.getKey()));
        }
    }
}
