package com.alibaba.datax.plugin.writer.doriswriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Doris Writer 的 Stage-2 集成测试：拉起真实 Doris（all-in-one 镜像），
 * 直接驱动 {@link DorisWriter} 的 Job/Task 代码路径，验证 writeRecord → flush → 落库。
 *
 * <p>本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过。</p>
 *
 * <p><b>为什么不用 Stream Load 的 Java 客户端</b>：插件自己实现了 HTTP 交互
 * （{@link DorisStreamLoadObserver} / {@link DorisCopyIntoObserver}），测试必须走插件代码，
 * 否则等于在验证另一个实现。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("Doris Writer 真实数据库集成测试")
public class DorisWriterIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String TABLE_STREAM_LOAD = "it_writer_stream_load";
    private static final String TABLE_TASK = "it_writer_task";

    @Container
    private static final GenericContainer<?> DORIS = DorisContainer.newContainer();

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        // 镜像 ready 只保证 BE 注册且进程活着，建表还需要 BE 上报磁盘容量，
        // 否则 CI 上会出现 Failed to find enough backend ... hdd disks count={}
        DorisContainer.awaitBackendReady(DORIS);
        try (Connection connection = DorisContainer.openConnection(DORIS, "")) {
            DorisContainer.execute(connection, "CREATE DATABASE IF NOT EXISTS " + DATABASE);
            createTable(connection, TABLE_STREAM_LOAD);
            createTable(connection, TABLE_TASK);
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!DORIS.isRunning()) {
            return;
        }
        try (Connection connection = DorisContainer.openConnection(DORIS, "")) {
            DorisContainer.execute(connection, "DROP DATABASE IF EXISTS " + DATABASE);
        }
    }

    private static void createTable(Connection connection, String table) throws Exception {
        DorisContainer.execute(connection, "CREATE TABLE " + DATABASE + "." + table + " ("
                + "id INT NOT NULL,"
                + "name VARCHAR(64) NOT NULL"
                + ") DISTRIBUTED BY HASH(id) BUCKETS 1");
    }

    @Test
    @DisplayName("Stream Load 写入：两行数据经 DorisWriterManager 真实导入并落库")
    public void testStreamLoadWriteRecords() throws Exception {
        Keys options = new OptionsBuilder(DATABASE, TABLE_STREAM_LOAD).format("csv").build();

        // 插件用 checkIsStreamLoad 决定走 Stream Load 还是 copy into。
        // 非 cloud 模式的 Doris 没有 copy into 依赖的内部 stage，这里必须判定为 Stream Load；
        // 若判成 copy into，写入一定会以 "Could not get the redirected address" 失败。
        assertTrue(DorisUtil.checkIsStreamLoad(options),
                "普通（非 cloud）Doris 必须走 Stream Load 分支");

        DorisWriterManager manager = new DorisWriterManager(options);
        try {
            manager.writeRecord("1\talice");
            manager.writeRecord("2\tbob");
        } finally {
            manager.close();
        }

        DorisContainer.awaitCount(DORIS, DATABASE, TABLE_STREAM_LOAD, 2);
        try (Connection connection = DorisContainer.openConnection(DORIS, DATABASE)) {
            assertEquals("alice", DorisContainer.queryString(
                    connection, "SELECT name FROM " + TABLE_STREAM_LOAD + " WHERE id = 1"));
            assertEquals("bob", DorisContainer.queryString(
                    connection, "SELECT name FROM " + TABLE_STREAM_LOAD + " WHERE id = 2"));
        }
    }

    @Test
    @DisplayName("Task.startWrite 端到端：Record 编码后写入目标表")
    public void testWriteViaTask() throws Exception {
        Configuration configuration = new OptionsBuilder(DATABASE, TABLE_TASK).format("csv").toConfiguration();

        DorisWriter.Task task = new DorisWriter.Task();
        task.setPluginJobConf(configuration);
        task.init();
        task.prepare();
        try {
            task.startWrite(new ListRecordReceiver(new Record[]{
                    record(10, "task-a"),
                    record(11, "task-b"),
                    record(12, "task-c")
            }));
        } finally {
            task.post();
            task.destroy();
        }

        DorisContainer.awaitCount(DORIS, DATABASE, TABLE_TASK, 3);
        try (Connection connection = DorisContainer.openConnection(DORIS, DATABASE)) {
            assertEquals(3, DorisContainer.queryInt(connection, "SELECT COUNT(*) FROM " + TABLE_TASK));
            assertEquals("task-b", DorisContainer.queryString(
                    connection, "SELECT name FROM " + TABLE_TASK + " WHERE id = 11"));
        }
    }

    @Test
    @DisplayName("行编码器：CSV 制表符分隔、null 输出 \\N；JSON 输出字段名映射")
    public void testRowCodec() {
        Record source = record(1, "x");

        DorisCodec csv = DorisCodecFactory.createCodec(
                new OptionsBuilder(DATABASE, TABLE_STREAM_LOAD).format("csv").build());
        assertEquals("1\tx", csv.codec(source));

        DorisCodec json = DorisCodecFactory.createCodec(
                new OptionsBuilder(DATABASE, TABLE_STREAM_LOAD).format("json").build());
        // DorisJsonCodec 内部用 HashMap 组装，字段顺序不保证，断言解析后的内容
        Map<String, Object> decoded = com.alibaba.fastjson2.JSON.parseObject(json.codec(source));
        assertEquals(2, decoded.size());
        assertEquals("1", decoded.get("id"));
        assertEquals("x", decoded.get("name"));

        // null 列必须编码成 \N，否则会被当成空串写进 NOT NULL 列
        Record withNull = record(2, null);
        assertEquals("2\t\\N", csv.codec(withNull));
    }

    private static Record record(long id, String name) {
        TestRecord record = new TestRecord();
        record.addColumn(new LongColumn(id));
        record.addColumn(new StringColumn(name));
        return record;
    }

    /** 按顺序把内存里的 Record 喂给 Writer，耗尽后返回 null 结束。 */
    private static final class ListRecordReceiver implements RecordReceiver {
        private final Record[] records;
        private int index;

        private ListRecordReceiver(Record[] records) {
            this.records = records;
        }

        @Override
        public Record getFromReader() {
            return index >= records.length ? null : records[index++];
        }

        @Override
        public void shutdown() {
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

    /** 组装 writer job 配置，避免每个用例重复拼 JSON。 */
    private static final class OptionsBuilder {
        private final String database;
        private final String table;
        private String format = "csv";

        private OptionsBuilder(String database, String table) {
            this.database = database;
            this.table = table;
        }

        private OptionsBuilder format(String format) {
            this.format = format;
            return this;
        }

        private Keys build() {
            return new Keys(toConfiguration());
        }

        private Configuration toConfiguration() {
            String loadProps = "csv".equals(format)
                    ? "{\"format\":\"csv\"}"
                    : "{\"format\":\"json\",\"strip_outer_array\":true}";
            String json = "{"
                    + "\"username\":\"" + DorisContainer.USERNAME + "\","
                    + "\"password\":\"" + DorisContainer.PASSWORD + "\","
                    + "\"column\":[\"id\",\"name\"],"
                    + "\"loadUrl\":[\"" + DorisContainer.loadUrl(DORIS) + "\"],"
                    // 关掉定时 flush：默认 30s 一次的调度线程会在断言期间再推一批
                    + "\"flushInterval\":600000,"
                    + "\"loadProps\":" + loadProps + ","
                    + "\"connection\":[{"
                    + "\"jdbcUrl\":\"" + DorisContainer.jdbcUrl(DORIS, database) + "\","
                    + "\"selectedDatabase\":\"" + database + "\","
                    + "\"table\":[\"" + table + "\"]"
                    + "}]"
                    + "}";
            Configuration configuration = Configuration.from(json);
            assertNotNull(configuration);
            return configuration;
        }
    }
}