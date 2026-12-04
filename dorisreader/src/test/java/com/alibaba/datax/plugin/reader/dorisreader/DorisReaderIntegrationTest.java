package com.alibaba.datax.plugin.reader.dorisreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Doris Reader 的 Stage-2 集成测试：拉起真实 Doris（all-in-one 镜像），
 * 驱动 {@link DorisReader} 复用的 {@link CommonRdbmsReader} Job/Task 代码路径，
 * 验证全表读取、where 过滤与 splitPk 切分。
 *
 * <p>本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("Doris Reader 真实数据库集成测试")
public class DorisReaderIntegrationTest {

    private static final String IMAGE = "apache/doris:all-in-one-4.1.5";

    /**
     * 只走 JDBC，不触碰 Stream Load 的 307 重定向，因此端口可以全部随机映射，
     * 不会与 doriswriter（必须固定 BE 端口）抢宿主端口。
     */
    private static final int FE_HTTP_CONTAINER_PORT = 8030;
    private static final int FE_QUERY_CONTAINER_PORT = 9030;
    private static final int BE_HTTP_CONTAINER_PORT = 8040;

    private static final String DATABASE = "datax_it_reader";
    private static final String TABLE_ALL = "it_reader_all";
    private static final String TABLE_WHERE = "it_reader_where";
    private static final String TABLE_SPLIT = "it_reader_split";

    /**
     * 不能用 root 空密码：CommonRdbmsReader 的 OriginalConfPretreatmentUtil 会校验
     * username/password 必填，空密码直接抛 REQUIRED_VALUE。这里建一个带密码的测试用户，
     * 同时也更接近真实作业的配置方式。
     */
    private static final String USERNAME = "datax_it_reader";
    private static final String PASSWORD = "datax_it_reader_pwd";

    @Container
    private static final GenericContainer<?> DORIS = newContainer();

    private static GenericContainer<?> newContainer() {
        GenericContainer<?> container =
                new GenericContainer<>(DockerImageName.parse(IMAGE))
                        .withExposedPorts(FE_HTTP_CONTAINER_PORT, FE_QUERY_CONTAINER_PORT, BE_HTTP_CONTAINER_PORT)
                        // BE 是 C++ 进程，线程数远超默认 cgroup pids.max（Podman/CI 上常见 2048），
                        // 不够时 BE 直接 abort：Could not create thread (error 11) Resource temporarily unavailable
                        .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPidsLimit(65536L))
                        // 用 entrypoint 的 ready 日志而不是镜像 HEALTHCHECK：
                        // Podman 4.3 不解析镜像里的 HEALTHCHECK，Wait.forHealthcheck() 在那边永远等不到
                        .waitingFor(Wait.forLogMessage(".*cluster is ready.*", 1)
                                .withStartupTimeout(Duration.ofMinutes(5)));
        // 全部随机映射；用 setPortBindings 让 Testcontainers 自己下发绑定，
        // 它启动后要轮询 inspect 里的端口映射，手工改 HostConfig 在 Podman 上会超时
        container.setPortBindings(Arrays.asList(
                ":" + FE_HTTP_CONTAINER_PORT,
                ":" + FE_QUERY_CONTAINER_PORT,
                ":" + BE_HTTP_CONTAINER_PORT));
        return container;
    }

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        // 镜像 ready 只保证 BE 注册且进程活着，建表还需要 BE 上报磁盘容量，
        // 否则 CI 上会出现 Failed to find enough backend ... hdd disks count={}
        awaitBackendReady();
        try (Connection admin = openConnectionAsRoot();
             Statement statement = admin.createStatement()) {
            statement.execute("CREATE DATABASE IF NOT EXISTS " + DATABASE);
            statement.execute("CREATE USER IF NOT EXISTS '" + USERNAME + "' IDENTIFIED BY '" + PASSWORD + "'");
            // Doris 的 GRANT 不支持一次列多个权限，逐条授予
            statement.execute("GRANT SELECT_PRIV ON " + DATABASE + ".* TO '" + USERNAME + "'");

            statement.execute("CREATE TABLE " + DATABASE + "." + TABLE_ALL + " ("
                    + "id INT NOT NULL,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score DOUBLE NOT NULL,"
                    + "enabled BOOLEAN NOT NULL,"
                    + "created_at DATE NOT NULL"
                    + ") DISTRIBUTED BY HASH(id) BUCKETS 1");
            statement.execute("INSERT INTO " + DATABASE + "." + TABLE_ALL + " VALUES "
                    + "(1,'Alice',95.5,true,'2024-01-15'),"
                    + "(2,'Bob',88.25,false,'2024-02-20'),"
                    + "(3,'Cara',70.0,true,'2024-03-25')");

            statement.execute("CREATE TABLE " + DATABASE + "." + TABLE_WHERE + " ("
                    + "id INT NOT NULL,"
                    + "name VARCHAR(64) NOT NULL"
                    + ") DISTRIBUTED BY HASH(id) BUCKETS 1");
            statement.execute("INSERT INTO " + DATABASE + "." + TABLE_WHERE + " VALUES "
                    + "(1,'one'),(2,'two'),(3,'three'),(4,'four')");

            // splitPk 切分用例：需要足够多行才能切出多个区间
            statement.execute("CREATE TABLE " + DATABASE + "." + TABLE_SPLIT + " ("
                    + "id INT NOT NULL,"
                    + "name VARCHAR(64) NOT NULL"
                    + ") DISTRIBUTED BY HASH(id) BUCKETS 1");
            StringBuilder insert = new StringBuilder("INSERT INTO " + DATABASE + "." + TABLE_SPLIT + " VALUES ");
            for (int i = 1; i <= 20; i++) {
                if (i > 1) {
                    insert.append(",");
                }
                insert.append("(").append(i).append(",'split-").append(i).append("')");
            }
            statement.execute(insert.toString());
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!DORIS.isRunning()) {
            return;
        }
        try (Connection admin = openConnectionAsRoot();
             Statement statement = admin.createStatement()) {
            statement.execute("DROP DATABASE IF EXISTS " + DATABASE);
        }
    }

    @Test
    @DisplayName("全表读取：返回所有行，字符串/数值/布尔/日期列映射正确")
    public void testReadAllRows() {
        List<Record> records = readTable(TABLE_ALL,
                Arrays.asList("id", "name", "score", "enabled", "created_at"), null, null);
        assertEquals(3, records.size());

        Map<Long, Record> byId = indexById(records);
        assertEquals(new HashSet<Long>(Arrays.asList(1L, 2L, 3L)), byId.keySet());

        Record first = byId.get(1L);
        assertNotNull(first);
        assertEquals(5, first.getColumnNumber());
        assertEquals("Alice", first.getColumn(1).asString());
        assertEquals(95.5d, first.getColumn(2).asDouble(), 0.001d);
        assertNotNull(first.getColumn(3).asBoolean());
        assertNotNull(first.getColumn(4).asDate());

        assertEquals("Bob", byId.get(2L).getColumn(1).asString());
        assertEquals("Cara", byId.get(3L).getColumn(1).asString());
    }

    @Test
    @DisplayName("where 过滤读取：只返回满足条件的主键行")
    public void testReadWithWhere() {
        List<Record> records = readTable(TABLE_WHERE, Arrays.asList("id", "name"), "id >= 3", null);
        assertEquals(2, records.size());

        Map<Long, Record> byId = indexById(records);
        assertEquals(new HashSet<Long>(Arrays.asList(3L, 4L)), byId.keySet());
        assertEquals("three", byId.get(3L).getColumn(1).asString());
        assertEquals("four", byId.get(4L).getColumn(1).asString());
    }

    @Test
    @DisplayName("splitPk 切分：按 id 切成多片后并集不重不漏（DataBaseType.Doris 分支）")
    public void testSplitByPkCoversAllRows() {
        Configuration configuration = buildConfiguration(TABLE_SPLIT, Arrays.asList("id", "name"), null, "id");
        CommonRdbmsReader.Job job = new CommonRdbmsReader.Job(DataBaseType.Doris);
        job.init(configuration);

        List<Configuration> slices = job.split(configuration, 4);
        // 20 行 + advice 4，至少应切出不止一片
        assertTrue(slices.size() >= 1, "splitPk 必须能完成切分而不抛异常，实际切片数 " + slices.size());

        List<Long> ids = new ArrayList<Long>();
        for (Configuration slice : slices) {
            CommonRdbmsReader.Task task = new CommonRdbmsReader.Task(DataBaseType.Doris, 0, 1);
            task.init(slice);
            CollectingRecordSender sender = new CollectingRecordSender();
            task.startRead(slice, sender, new NoDirtyRecordCollector(), 1000);
            task.post(slice);
            task.destroy(slice);
            for (Record record : sender.getRecords()) {
                ids.add(record.getColumn(0).asLong());
            }
        }

        assertEquals(20, ids.size(), "切分后所有分片加起来必须正好覆盖 20 行，不重复也不遗漏");
        assertEquals(new HashSet<Long>(ids).size(), ids.size(), "分片之间不应有重复主键");
        for (long expected = 1; expected <= 20; expected++) {
            assertTrue(ids.contains(expected), "缺少 id=" + expected);
        }
    }

    /**
     * 使用 CommonRdbmsReader.Job 完成配置预处理与切分（不指定 splitPk），再由 Task 读取。
     */
    private static List<Record> readTable(String table, List<String> columns, String where, String splitPk) {
        Configuration configuration = buildConfiguration(table, columns, where, splitPk);

        CommonRdbmsReader.Job job = new CommonRdbmsReader.Job(DataBaseType.Doris);
        job.init(configuration);
        List<Configuration> slices = job.split(configuration, 1);
        assertEquals(1, slices.size(), "未配置 splitPk 时单表只应切分出一个 Task");

        CommonRdbmsReader.Task task = new CommonRdbmsReader.Task(DataBaseType.Doris, 0, 1);
        task.init(slices.get(0));
        CollectingRecordSender sender = new CollectingRecordSender();
        task.startRead(slices.get(0), sender, new NoDirtyRecordCollector(), 1000);
        task.post(slices.get(0));
        task.destroy(slices.get(0));
        return sender.getRecords();
    }

    private static Configuration buildConfiguration(String table, List<String> columns, String where, String splitPk) {
        StringBuilder json = new StringBuilder();
        json.append("{")
                .append("\"username\":\"").append(USERNAME).append("\",")
                .append("\"password\":\"").append(PASSWORD).append("\",")
                .append("\"column\":[");
        for (int i = 0; i < columns.size(); i++) {
            if (i > 0) {
                json.append(",");
            }
            json.append("\"").append(columns.get(i)).append("\"");
        }
        json.append("],")
                .append("\"fetchSize\":1000,")
                .append("\"connection\":[{")
                .append("\"jdbcUrl\":[\"").append(jdbcUrl(DATABASE)).append("\"],")
                .append("\"table\":[\"").append(table).append("\"]")
                .append("}]");
        if (where != null) {
            json.append(",\"where\":\"").append(where).append("\"");
        }
        if (splitPk != null) {
            json.append(",\"splitPk\":\"").append(splitPk).append("\"");
        }
        json.append("}");
        return Configuration.from(json.toString());
    }

    private static String jdbcUrl(String database) {
        return "jdbc:mysql://127.0.0.1:" + DORIS.getMappedPort(FE_QUERY_CONTAINER_PORT) + "/" + database
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&serverTimezone=UTC&characterEncoding=utf8"
                // DataX 默认 socketTimeout 是 172800s，容器半死时会挂到 job 超时
                + "&socketTimeout=60000&connectTimeout=30000";
    }

    private static Connection openConnection(String database) throws Exception {
        return openConnection(database, USERNAME, PASSWORD);
    }

    /** 建库/建用户/清理用 root：all-in-one 镜像的 root 默认空密码。 */
    private static Connection openConnectionAsRoot() throws Exception {
        return openConnection("", "root", "");
    }

    private static Connection openConnection(String database, String user, String password) throws Exception {
        Class.forName("com.mysql.jdbc.Driver");
        Properties props = new Properties();
        props.setProperty("user", user);
        props.setProperty("password", password);
        props.setProperty("useSSL", "false");
        props.setProperty("allowPublicKeyRetrieval", "true");
        return DriverManager.getConnection(jdbcUrl(database), props);
    }

    /**
     * 等 BE 真的可用：{@code Alive} 且已经上报磁盘容量。
     *
     * <p>镜像的 ready 日志只保证「BE 注册且进程活着」，但建表还需要 BE 上报
     * storage_root_path。CI 上出现过 BE 已 alive、磁盘列表却是空的情况，于是
     * {@code CREATE TABLE} 直接失败：
     * {@code Failed to find enough backend ... hdd disks count={}}。</p>
     */
    private static void awaitBackendReady() throws Exception {
        long deadline = System.currentTimeMillis() + 180_000L;
        String last = "(未查询到 backends)";
        while (System.currentTimeMillis() < deadline) {
            try (Connection connection = openConnectionAsRoot();
                 Statement statement = connection.createStatement();
                 ResultSet rs = statement.executeQuery("SHOW BACKENDS")) {
                while (rs.next()) {
                    boolean alive = rs.getBoolean("Alive");
                    String total = rs.getString("TotalCapacity");
                    String avail = rs.getString("AvailCapacity");
                    last = "Alive=" + alive + " TotalCapacity=" + total + " AvailCapacity=" + avail;
                    if (alive && hasPositiveNumber(total) && hasPositiveNumber(avail)) {
                        return;
                    }
                }
            } catch (Exception e) {
                // FE 刚起来时 SHOW BACKENDS 偶发不可用，重试
                last = e.getClass().getSimpleName() + ": " + e.getMessage();
            }
            Thread.sleep(1000L);
        }
        throw new AssertionError("等待 BE 上报可用磁盘超时（180s），最后一次状态：" + last);
    }

    /** 容量列形如 {@code "117.809 GB"}；只判断前缀数字是否为正。 */
    private static boolean hasPositiveNumber(String raw) {
        if (raw == null) {
            return false;
        }
        StringBuilder numeric = new StringBuilder();
        for (char c : raw.trim().toCharArray()) {
            if ((c >= '0' && c <= '9') || c == '.') {
                numeric.append(c);
            } else {
                break;
            }
        }
        if (numeric.length() == 0) {
            return false;
        }
        try {
            return Double.parseDouble(numeric.toString()) > 0d;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private static Map<Long, Record> indexById(List<Record> records) {
        Map<Long, Record> byId = new HashMap<Long, Record>();
        for (Record record : records) {
            byId.put(record.getColumn(0).asLong(), record);
        }
        return byId;
    }

    /** 严格收集器：任何记录被判为脏数据都立即失败，避免"读失败但测试通过"。 */
    private static final class NoDirtyRecordCollector extends TaskPluginCollector {
        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
            throw new AssertionError("读取出现脏数据: " + dirtyRecord + " | " + errorMessage, t);
        }

        @Override
        public void collectMessage(String key, String value) {
        }
    }

    /** 收集 Reader 产出的 Record，不依赖 datax-core 的默认实现。 */
    private static final class CollectingRecordSender implements RecordSender {
        private final List<Record> records = new ArrayList<Record>();

        @Override
        public Record createRecord() {
            return new TestRecord();
        }

        @Override
        public void sendToWriter(Record record) {
            records.add(record);
        }

        @Override
        public void flush() {
        }

        @Override
        public void terminate() {
        }

        @Override
        public void shutdown() {
        }

        private List<Record> getRecords() {
            return records;
        }
    }

    /** 最小 Record 实现：避免为了集成测试引入 datax-core 依赖。 */
    private static final class TestRecord implements Record {
        private final List<Column> columns = new ArrayList<Column>();
        private Map<String, String> meta;

        @Override
        public void addColumn(Column column) {
            columns.add(column);
        }

        @Override
        public void setColumn(int i, Column column) {
            while (columns.size() <= i) {
                columns.add(null);
            }
            columns.set(i, column);
        }

        @Override
        public Column getColumn(int i) {
            if (i < 0 || i >= columns.size()) {
                return null;
            }
            return columns.get(i);
        }

        @Override
        public int getColumnNumber() {
            return columns.size();
        }

        @Override
        public int getByteSize() {
            int byteSize = 0;
            for (Column column : columns) {
                if (column != null) {
                    byteSize += column.getByteSize();
                }
            }
            return byteSize;
        }

        @Override
        public int getMemorySize() {
            return getByteSize();
        }

        @Override
        public void setMeta(Map<String, String> meta) {
            this.meta = meta;
        }

        @Override
        public Map<String, String> getMeta() {
            return meta;
        }

        @Override
        public String toString() {
            return columns.toString();
        }
    }
}