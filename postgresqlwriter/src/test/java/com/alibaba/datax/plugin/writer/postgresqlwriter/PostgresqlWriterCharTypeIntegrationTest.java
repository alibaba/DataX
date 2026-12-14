package com.alibaba.datax.plugin.writer.postgresqlwriter;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.testsupport.RdbmsConfigBuilder;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.testsupport.containers.DataxContainers;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PostgreSQL Writer char 类型列集成测试（#1928）：通过 Testcontainers 拉起真实 PostgreSQL，
 * 驱动与插件运行时相同的写入路径，覆盖 CHAR(2)/VARCHAR(2)/内部 "char" 列的 insert 与 upsert。
 *
 * <p>背景：JDBC 元数据只给出不带长度的类型名（{@code DBUtil.getColumnMetaData} 只取
 * {@code getColumnTypeName()}）。旧占位符 {@code ?::char} 在 PostgreSQL 中等价于
 * {@code character(1)}，会把 {@code '01'} 截断成 {@code '0'}（写入 CHAR(2) 后显示为 {@code '0 '}）。
 * 修复后 char/character/bpchar 统一走 {@code ?::varchar}，长度校验与定长补齐交给目标列自身语义。</p>
 *
 * <p>官方 pgjdbc 对 CHAR(2) 报 {@code bpchar}，字面场景不截断；用例同时通过包装真实连接
 * 仅改写 {@code getColumnTypeName()} 模拟把 CHAR(2) 报成 {@code char}/{@code character}
 * 的驱动或方言，稳定复现 issue 中的 {@code ?::char} 路径。</p>
 *
 * <p>本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("PostgreSQL Writer char 类型列真实数据库集成测试")
public class PostgresqlWriterCharTypeIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String USERNAME = DataxContainers.USERNAME;
    private static final String PASSWORD = DataxContainers.PASSWORD;

    private static final String TABLE_CHAR = "it_pg_writer_char";
    private static final String TABLE_INTERNAL_CHAR = "it_pg_writer_internal_char";
    private static final String TABLE_UPSERT = "it_pg_writer_char_upsert";

    @Container
    private static final PostgreSQLContainer<?> POSTGRESQL = DataxContainers.postgres(DATABASE);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE_CHAR);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_INTERNAL_CHAR);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_UPSERT);
            // c2: 普通定长 char(2)（官方 pgjdbc 报 bpchar）；v2: varchar(2)
            statement.execute("CREATE TABLE " + TABLE_CHAR + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "c2 CHAR(2),"
                    + "v2 VARCHAR(2))");
            // cc: PostgreSQL 内部单字节 "char" 类型（pg_type.typname = char）
            statement.execute("CREATE TABLE " + TABLE_INTERNAL_CHAR + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "cc \"char\")");
            statement.execute("CREATE TABLE " + TABLE_UPSERT + " ("
                    + "id BIGINT NOT NULL PRIMARY KEY,"
                    + "c2 CHAR(2),"
                    + "v2 VARCHAR(2))");
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!POSTGRESQL.isRunning()) {
            return;
        }
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE_CHAR);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_INTERNAL_CHAR);
            statement.execute("DROP TABLE IF EXISTS " + TABLE_UPSERT);
        }
    }

    @BeforeEach
    public void cleanTables() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("TRUNCATE TABLE " + TABLE_CHAR);
            statement.execute("TRUNCATE TABLE " + TABLE_INTERNAL_CHAR);
            statement.execute("TRUNCATE TABLE " + TABLE_UPSERT);
        }
    }

    @Test
    @DisplayName("官方驱动现状：CHAR(2) 元数据为 bpchar，占位符 ?::varchar，值完整落库且补齐语义不变")
    public void stockPgJdbcCharColumnsKeepFullValue() throws Exception {
        try (Connection connection = openConnection()) {
            Triple<List<String>, List<Integer>, List<String>> meta =
                    DBUtil.getColumnMetaData(connection, TABLE_CHAR, "id,c2,v2");
            assertEquals(Arrays.asList("id", "c2", "v2"), meta.getLeft());
            assertEquals(Arrays.asList("int8", "bpchar", "varchar"), meta.getRight(),
                    "官方 pgjdbc 对 CHAR(2) 列返回的类型名是 bpchar");
        }

        WriteResult result = write(TABLE_CHAR, Arrays.asList("id", "c2", "v2"),
                Arrays.asList(
                        TestRecords.row(1L, "01", "01"),
                        TestRecords.row(2L, "1", "1"),
                        TestRecords.row(3L, null, null)));

        assertEquals("INSERT INTO " + TABLE_CHAR + " (id,c2,v2) VALUES(?::int8,?::varchar,?::varchar)",
                result.sql, "char/bpchar 占位符应为无长度 varchar，避免任何 1 字符截断");

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, c2, length(c2), octet_length(c2), v2 FROM " + TABLE_CHAR
                             + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong(1));
            assertEquals("01", rs.getString(2), "char(2) 列的 '01' 不能被截断");
            assertEquals(2, rs.getInt(3));
            assertEquals(2, rs.getInt(4));
            assertEquals("01", rs.getString(5));

            assertTrue(rs.next());
            assertEquals(2L, rs.getLong(1));
            // char(2) 的补齐语义保留：'1' 物理存储为 '1 '（2 字节）
            assertEquals("1 ", rs.getString(2));
            assertEquals(2, rs.getInt(4), "char(2) 应按列宽补齐到 2 字节");
            assertEquals("1", rs.getString(5));

            assertTrue(rs.next());
            assertEquals(3L, rs.getLong(1));
            assertNull(rs.getString(2));
            assertNull(rs.getString(5));
            assertTrue(rs.wasNull());
        }
    }

    @Test
    @DisplayName("复现回归：驱动把 CHAR(2) 类型名报成 char/character 时，?::char 截断已修复")
    public void driverReportingTypeNameCharNoLongerTruncates() throws Exception {
        long id = 10L;
        for (String reportedTypeName : new String[]{"char", "character"}) {
            Map<String, String> typeNameOverrides = new HashMap<String, String>();
            typeNameOverrides.put("bpchar", reportedTypeName);

            WriteResult result = write(TABLE_CHAR, Arrays.asList("id", "c2", "v2"),
                    Collections.<Record>singletonList(TestRecords.row(id, "01", "01")),
                    TestCollectors.noDirty(),
                    new MetadataRewritingConnectionFactory(typeNameOverrides));

            assertEquals("INSERT INTO " + TABLE_CHAR + " (id,c2,v2) VALUES(?::int8,?::varchar,?::varchar)",
                    result.sql, "驱动报 " + reportedTypeName + " 时也必须走 ?::varchar");
            String stored = readString(TABLE_CHAR, "c2", id);
            assertEquals("01", stored,
                    "CHAR(2) 列写入 '01' 被截断成 [" + stored + "] (length=" + stored.length()
                            + ")，生成 SQL: " + result.sql);
            assertEquals(2, readInt(TABLE_CHAR, "octet_length(c2)", id));
            id++;
        }
    }

    @Test
    @DisplayName("超长值仍按列语义报错：'abc' 写 CHAR(2) 记为脏数据，不静默截断落库")
    public void overlengthValueStillRejected() throws Exception {
        try (Connection connection = openConnection();
             PreparedStatement ps = connection.prepareStatement(
                     "INSERT INTO " + TABLE_CHAR + " (id, c2) VALUES (20, ?)")) {
            ps.setString(1, "abc");
            SQLException e = assertThrows(SQLException.class, ps::executeUpdate);
            assertTrue(e.getMessage().contains("value too long"), e.getMessage());
        }

        TestCollectors.Counting collector = TestCollectors.counting();
        WriteResult result = write(TABLE_CHAR, Arrays.asList("id", "c2", "v2"),
                Collections.<Record>singletonList(TestRecords.row(20L, "abc", null)),
                collector, null);

        assertEquals(1, collector.getDirtyCount(), "超长值应当走单行脏数据回收路径，SQL: " + result.sql);
        assertTrue(collector.getLastErrorMessage() != null
                        && collector.getLastErrorMessage().contains("value too long"),
                "报错应指向列长度校验: " + collector.getLastErrorMessage());
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT COUNT(*) FROM " + TABLE_CHAR + " WHERE id = 20")) {
            assertTrue(rs.next());
            assertEquals(0L, rs.getLong(1), "超长值不能被静默截断后落库");
        }
    }

    @Test
    @DisplayName("对照：内部 \"char\" 列落 '0'，与不带 cast 的普通 INSERT 一致")
    public void internalCharColumnMatchesPlainInsert() throws Exception {
        WriteResult result = write(TABLE_INTERNAL_CHAR, Arrays.asList("id", "cc"),
                Collections.<Record>singletonList(TestRecords.row(1L, "01")));
        assertEquals("INSERT INTO " + TABLE_INTERNAL_CHAR + " (id,cc) VALUES(?::int8,?::varchar)",
                result.sql);

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("INSERT INTO " + TABLE_INTERNAL_CHAR + " (id, cc) VALUES (2, '01')");
        }

        String writtenByDataX = readString(TABLE_INTERNAL_CHAR, "cc", 1L);
        String writtenByPlainInsert = readString(TABLE_INTERNAL_CHAR, "cc", 2L);
        assertEquals("0", writtenByDataX, "内部 \"char\" 列只有 1 字节");
        assertEquals(writtenByPlainInsert, writtenByDataX,
                "内部 \"char\" 列的截断是列自身语义，普通 INSERT 同样落 '0'");
    }

    @Test
    @DisplayName("upsert 路径：CHAR(2) 列冲突更新与新插入均完整保留 '02'/'03'")
    public void upsertCharColumnsKeepFullValue() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("INSERT INTO " + TABLE_UPSERT + " (id,c2,v2) VALUES (1,'00','xx')");
        }

        Configuration jobConf = RdbmsConfigBuilder.writer()
                .username(USERNAME)
                .password(PASSWORD)
                .jdbcUrl(POSTGRESQL.getJdbcUrl())
                .table(TABLE_UPSERT)
                .columns("id", "c2", "v2")
                .batchSize(2)
                .writeMode("upsert")
                .set("uniqueIndexColumn", Collections.singletonList("id"))
                .build();

        writeWithPlugin(jobConf, Arrays.asList(
                TestRecords.row(1L, "02", "bb"),
                TestRecords.row(2L, "03", "cc")));

        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, c2, octet_length(c2), v2 FROM " + TABLE_UPSERT + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(1L, rs.getLong(1));
            assertEquals("02", rs.getString(2), "冲突更新后 char(2) 值不能被截断");
            assertEquals(2, rs.getInt(3));
            assertEquals("bb", rs.getString(4));

            assertTrue(rs.next());
            assertEquals(2L, rs.getLong(1));
            assertEquals("03", rs.getString(2), "upsert 新插入的 char(2) 值不能被截断");
            assertEquals(2, rs.getInt(3));
            assertEquals("cc", rs.getString(4));
        }
    }

    // ---------------------------------------------------------------------
    // 写入与读取辅助
    // ---------------------------------------------------------------------

    private static final class WriteResult {
        final String sql;

        WriteResult(String sql) {
            this.sql = sql;
        }
    }

    private static WriteResult write(String table, List<String> columns, List<Record> records) throws Exception {
        return write(table, columns, records, TestCollectors.noDirty(), null);
    }

    /**
     * 与插件运行时同一条写入路径：Job 预处理/切分得到 slice，再由 PgCommonWriter.Task
     * （PostgresqlWriter.Task 内部实际使用的实现类）执行写入。
     *
     * @param connectionFactory 为 null 时用真实连接；非 null 时在其上包装元数据
     */
    private static WriteResult write(String table, List<String> columns, List<Record> records,
                                     TaskPluginCollector collector,
                                     ConnectionFactory connectionFactory) throws Exception {
        Configuration jobConf = RdbmsConfigBuilder.writer()
                .username(USERNAME)
                .password(PASSWORD)
                .jdbcUrl(POSTGRESQL.getJdbcUrl())
                .table(table)
                .columns(columns)
                .batchSize(2)
                .build();

        PostgresqlWriter.Job job = new PostgresqlWriter.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        job.prepare();
        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单表写入应当只切分出一个 Task");
        Configuration slice = slices.get(0);

        InspectableTask task = new InspectableTask(slice);
        task.init(slice);
        task.prepare(slice);

        Connection connection = openConnection();
        if (connectionFactory != null) {
            connection = connectionFactory.wrap(connection);
        }
        // startWriteWithConnection 会在结束时关闭传入连接，这里不再单独关闭
        task.startWriteWithConnection(TestRecords.receiver(records), collector, connection);
        String sql = task.generatedSql();

        task.post(slice);
        task.destroy(slice);
        job.post();
        job.destroy();
        return new WriteResult(sql);
    }

    /**
     * 驱动真实插件类：PostgresqlWriter.Job 完成校验/预处理/切分，PostgresqlWriter.Task 写入。
     */
    private static void writeWithPlugin(Configuration jobConf, List<Record> records) {
        PostgresqlWriter.Job job = new PostgresqlWriter.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        job.prepare();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size(), "单表写入应当只切分出一个 Task");

        PostgresqlWriter.Task task = new PostgresqlWriter.Task();
        task.setPluginJobConf(slices.get(0));
        // 写入失败会被 CommonRdbmsWriter 当作脏数据吞掉，这里用严格收集器让它直接失败
        task.setTaskPluginCollector(TestCollectors.noDirty());
        task.init();
        task.prepare();
        task.startWrite(TestRecords.receiver(records));
        task.post();
        task.destroy();

        job.post();
        job.destroy();
    }

    private static String readString(String table, String column, long id) throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT " + column + " FROM " + table + " WHERE id = " + id)) {
            assertTrue(rs.next(), table + " 中应当存在 id=" + id + " 的行");
            return rs.getString(1);
        }
    }

    private static int readInt(String table, String expression, long id) throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT " + expression + " FROM " + table + " WHERE id = " + id)) {
            assertTrue(rs.next(), table + " 中应当存在 id=" + id + " 的行");
            return rs.getInt(1);
        }
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(POSTGRESQL.getJdbcUrl(), USERNAME, PASSWORD);
    }

    /**
     * 包一层 PgCommonWriter.Task，暴露实际生成的 SQL。
     */
    private static final class InspectableTask extends PgCommonWriter.Task {
        InspectableTask(Configuration slice) {
            super(slice);
        }

        String generatedSql() {
            return this.writeRecordSql;
        }
    }

    // ---------------------------------------------------------------------
    // 连接包装：只改写 ResultSetMetaData#getColumnTypeName 的返回值
    // ---------------------------------------------------------------------

    private interface ConnectionFactory {
        Connection wrap(Connection connection) throws Exception;
    }

    /**
     * 用 JDK 动态代理包装一条真实 JDBC 连接：保留真实建表/预编译/执行/事务行为，
     * 仅把元数据探测（select ... where 1=2）返回的类型名按映射改写，
     * 用来模拟把 char(n) 报成 char/character 的驱动或方言。
     */
    private static final class MetadataRewritingConnectionFactory implements ConnectionFactory {
        private final Map<String, String> typeNameOverrides;

        MetadataRewritingConnectionFactory(Map<String, String> typeNameOverrides) {
            this.typeNameOverrides = typeNameOverrides;
        }

        @Override
        public Connection wrap(final Connection delegate) {
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    new InvocationHandler() {
                        @Override
                        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                            Object result = invokeDelegate(delegate, method, args);
                            if ("createStatement".equals(method.getName()) && result instanceof Statement) {
                                return wrapStatement((Statement) result);
                            }
                            return result;
                        }
                    });
        }

        private Statement wrapStatement(final Statement delegate) {
            return (Statement) Proxy.newProxyInstance(
                    Statement.class.getClassLoader(),
                    new Class<?>[]{Statement.class},
                    new InvocationHandler() {
                        @Override
                        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                            Object result = invokeDelegate(delegate, method, args);
                            if ("executeQuery".equals(method.getName()) && result instanceof ResultSet) {
                                return wrapResultSet((ResultSet) result);
                            }
                            return result;
                        }
                    });
        }

        private ResultSet wrapResultSet(final ResultSet delegate) {
            return (ResultSet) Proxy.newProxyInstance(
                    ResultSet.class.getClassLoader(),
                    new Class<?>[]{ResultSet.class},
                    new InvocationHandler() {
                        @Override
                        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                            Object result = invokeDelegate(delegate, method, args);
                            if ("getMetaData".equals(method.getName()) && result instanceof ResultSetMetaData) {
                                return wrapMetaData((ResultSetMetaData) result);
                            }
                            return result;
                        }
                    });
        }

        private ResultSetMetaData wrapMetaData(final ResultSetMetaData delegate) {
            return (ResultSetMetaData) Proxy.newProxyInstance(
                    ResultSetMetaData.class.getClassLoader(),
                    new Class<?>[]{ResultSetMetaData.class},
                    new InvocationHandler() {
                        @Override
                        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                            Object result = invokeDelegate(delegate, method, args);
                            if ("getColumnTypeName".equals(method.getName()) && result instanceof String) {
                                String override = typeNameOverrides.get(result);
                                if (override != null) {
                                    return override;
                                }
                            }
                            return result;
                        }
                    });
        }

        private static Object invokeDelegate(Object delegate, Method method, Object[] args) throws Throwable {
            try {
                return method.invoke(delegate, args);
            } catch (InvocationTargetException e) {
                throw e.getTargetException();
            }
        }
    }
}
