package com.alibaba.datax.plugin.writer.polardbowriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.statistics.PerfTrace;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.reader.polardboreader.PolarDBOReader;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@EnabledIfEnvironmentVariable(named = "POLARDBO_JDBC_URL", matches = ".+")
class PolarDBOWriterIntegrationTest {
    private static final TaskPluginCollector FAIL_ON_DIRTY_RECORD = new TaskPluginCollector() {
        @Override
        public void collectDirtyRecord(Record record, Throwable cause, String message) {
            throw new AssertionError("Unexpected dirty record: " + message, cause);
        }

        @Override
        public void collectMessage(String key, String value) {
        }
    };

    @BeforeAll
    static void initializeTaskMetrics() {
        PerfTrace.getInstance(false, 0, 0, false);
    }

    @AfterAll
    static void resetTaskMetrics() {
        PerfTrace.reset();
    }

    @Test
    void roundTripsOracleTypesAcrossNumberSplits() throws Exception {
        String url = System.getenv("POLARDBO_JDBC_URL");
        String user = System.getenv("POLARDBO_USERNAME");
        String password = System.getenv("POLARDBO_PASSWORD");
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String source = "dx_src_" + suffix;
        String target = "dx_dst_" + suffix;
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement sql = conn.createStatement()) {
            sql.execute("CREATE TABLE " + source + " (id NUMBER(10), label VARCHAR2(40), amount NUMBER(22,4),"
                    + " created_at DATE, enabled BOOLEAN, bits BIT(3), payload RAW(16), seq SMALLSERIAL,"
                    + " notes CLOB, content BLOB, local_name NVARCHAR2(80), clock_time TIME, bytes BYTEA, dates sys.date[],"
                    + " pg_day pg_catalog.date, pg_dates pg_catalog.date[], timestamps TIMESTAMP[])");
            try {
                sql.execute("CREATE TABLE " + target + " (LIKE " + source + " INCLUDING DEFAULTS)");
                sql.execute("INSERT INTO " + source + " (id, label, amount, created_at, enabled, bits, payload) VALUES"
                        + " (1, '同步', 123456789012345678.9012, TIMESTAMP '2025-01-02 13:45:06', true, B'010', hextoraw('000AFF')),"
                        + " (9, 'DataX', -1.0001, NULL, false, B'101', NULL), (NULL, NULL, NULL, NULL, NULL, NULL, NULL)");

                sql.execute("UPDATE " + source + " SET notes='CLOB text', content=hextoraw('00ff0a00'),"
                        + " local_name='本地名称', clock_time=TIME '13:45:06' WHERE id=1");

                sql.execute("UPDATE " + source + " SET bytes=decode('0080ff','hex'),"
                        + " dates=ARRAY[[sys.date '2025-01-02 13:45:06',NULL],"
                        + " [NULL,sys.date '2024-02-29 23:59:58']],"
                        + " pg_day=pg_catalog.date '2024-02-29', pg_dates=ARRAY[pg_catalog.date '2024-02-29',NULL],"
                        + " timestamps=ARRAY[TIMESTAMP '2025-01-02 13:45:06.123456',NULL] WHERE id=1");
                sql.execute("UPDATE " + source + " SET dates=ARRAY[]::sys.date[] WHERE id=9");

                Configuration reader = Configuration.newDefault();
                reader.set("username", user);
                reader.set("password", password);
                // 公共 Reader 按布尔值读取 BOOLEAN 和 BIT。显式转为文本以保留 NULL 和多位比特串。
                reader.set("column", Arrays.asList("id", "label", "amount", "created_at", "enabled::text",
                        "bits::text", "payload", "seq", "notes", "content", "local_name", "clock_time",
                        "bytes", "dates", "pg_day", "pg_dates", "timestamps"));
                reader.set("connection[0].table", Collections.singletonList(source));
                reader.set("connection[0].jdbcUrl", Collections.singletonList(url));
                Configuration writer = reader.clone();
                writer.set("column", Collections.singletonList("*"));
                writer.set("connection[0].table", Collections.singletonList(target));
                writer.set("connection[0].jdbcUrl", url);
                writer.set("batchSize", 2);
                reader.set("splitPk", "id");
                reader.set("fetchSize", 1);

                runJob(reader, writer);

                try (ResultSet result = sql.executeQuery("SELECT (SELECT count(*) FROM " + target + "),"
                        + " (SELECT count(*) FROM (SELECT * FROM " + source
                        + " EXCEPT ALL SELECT * FROM " + target + ") missing)")) {
                    assertTrue(result.next());
                    assertEquals(3, result.getInt(1));
                    assertEquals(0, result.getInt(2));
                }
            } finally {
                sql.execute("DROP TABLE IF EXISTS " + target);
                sql.execute("DROP TABLE " + source);
            }
        }
    }

    @Test
    void upsertsComplexTypesWithPostgresqlOptions() throws Exception {
        String url = System.getenv("POLARDBO_JDBC_URL");
        String user = System.getenv("POLARDBO_USERNAME");
        String password = System.getenv("POLARDBO_PASSWORD");
        String table = "dx_upsert_" + UUID.randomUUID().toString().replace("-", "");
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement sql = conn.createStatement()) {
            sql.execute("CREATE TABLE " + table + " (id integer primary key, label text, uid uuid,"
                    + " doc jsonb, tags text[], markup xml, span text, events sys.date[])");
            try {
                sql.execute("INSERT INTO " + table + " (id, label) VALUES (1, 'original')");
                Configuration reader = Configuration.newDefault();
                reader.set("username", user);
                reader.set("password", password);
                reader.set("connection[0].jdbcUrl", Collections.singletonList(url));
                String select = "SELECT id, '%s'::text, '123e4567-e89b-12d3-a456-426614174000'::uuid,"
                        + " '{\"k\":1}'::jsonb, ARRAY[['a,b', NULL], ['c', 'd']]::text[][],"
                        + " '<a>1</a>'::xml, '[1,3)'::int4range, '[\"2024-02-29 23:59:58\",null]'::text"
                        + " FROM generate_series(%d,%d) AS s(id)";
                reader.set("connection[0].querySql", Collections.singletonList(String.format(select, "incoming", 1, 2)));
                Configuration writer = Configuration.newDefault();
                writer.set("username", user);
                writer.set("password", password);
                writer.set("connection[0].jdbcUrl", url);
                writer.set("connection[0].table", Collections.singletonList(table));
                writer.set("column", Arrays.asList("id", "label", "uid", "doc", "tags", "markup", "span", "events"));
                writer.set("writeMode", "upsert");
                writer.set("uniqueIndexColumn", Collections.singletonList("id"));
                writer.set("updateColumns", Arrays.asList("uid", "doc", "tags", "markup", "span", "events"));
                runJob(reader, writer);

                writer.set("conflictMode", "ignore");
                reader.set("connection[0].querySql", Collections.singletonList(String.format(select, "ignored", 2, 3)));
                runJob(reader, writer);

                try (ResultSet rows = sql.executeQuery("SELECT id, label FROM " + table
                        + " WHERE uid = '123e4567-e89b-12d3-a456-426614174000'::uuid AND doc = '{\"k\":1}'::jsonb"
                        + " AND tags = ARRAY[['a,b', NULL], ['c', 'd']]::text[][] AND markup::text = '<a>1</a>'"
                        + " AND span = '[1,3)' AND pg_typeof(events) = 'sys.date[]'::regtype"
                        + " AND array_length(events,1) = 2 AND events[2] IS NULL"
                        + " AND events[1]::timestamp = TIMESTAMP '2024-02-29 23:59:58' ORDER BY id")) {
                    int id = 0;
                    for (String expected : Arrays.asList("original", "incoming", "ignored")) {
                        assertTrue(rows.next());
                        assertEquals(++id, rows.getInt(1));
                        assertEquals(expected, rows.getString(2));
                    }
                }
            } finally {
                sql.execute("DROP TABLE " + table);
            }
        }
    }

    @Test
    void roundTripsPostgisWithSrid() throws Exception {
        String url = System.getenv("POLARDBO_JDBC_URL");
        String user = System.getenv("POLARDBO_USERNAME");
        String password = System.getenv("POLARDBO_PASSWORD");
        String table = "dx_spatial_" + UUID.randomUUID().toString().replace("-", "");
        try (Connection conn = DriverManager.getConnection(url, user, password);
             Statement sql = conn.createStatement()) {
            try (ResultSet types = sql.executeQuery("SELECT to_regtype('geometry'), to_regtype('geography')")) {
                types.next();
                assumeTrue(types.getString(1) != null && types.getString(2) != null, "PostGIS is required");
            }
            sql.execute("CREATE TABLE " + table + " (id integer, geom geometry(Point,4326), geog geography(Point,4326))");
            try {
                Configuration reader = Configuration.newDefault();
                reader.set("username", user);
                reader.set("password", password);
                reader.set("connection[0].jdbcUrl", Collections.singletonList(url));
                reader.set("connection[0].querySql", Collections.singletonList(
                        "SELECT 1, ST_GeomFromEWKT('SRID=4326;POINT(1 2)'), 'SRID=4326;POINT(3 4)'::geography"
                                + " UNION ALL SELECT 2, NULL::geometry, NULL::geography"));
                Configuration writer = Configuration.newDefault();
                writer.set("username", user);
                writer.set("password", password);
                writer.set("column", Arrays.asList("id", "geom", "geog"));
                writer.set("connection[0].jdbcUrl", url);
                writer.set("connection[0].table", Collections.singletonList(table));
                runJob(reader, writer);

                try (ResultSet rows = sql.executeQuery("SELECT ST_AsEWKT(geom), ST_AsEWKT(geog::geometry) FROM "
                        + table + " ORDER BY id")) {
                    assertTrue(rows.next());
                    assertEquals("SRID=4326;POINT(1 2)", rows.getString(1));
                    assertEquals("SRID=4326;POINT(3 4)", rows.getString(2));
                    assertTrue(rows.next());
                    assertNull(rows.getString(1));
                    assertNull(rows.getString(2));
                }
            } finally {
                sql.execute("DROP TABLE " + table);
            }
        }
    }

    private static void runJob(Configuration reader, Configuration writer) {
        PolarDBOReader.Job readerJob = new PolarDBOReader.Job();
        PolarDBOWriter.Job writerJob = new PolarDBOWriter.Job();
        readerJob.setPluginJobConf(reader.clone());
        writerJob.setPluginJobConf(writer.clone());
        try {
            readerJob.init();
            writerJob.init();
            readerJob.prepare();
            writerJob.prepare();
            List<Configuration> reads = readerJob.split(2);
            if (reader.getString("splitPk") != null) {
                assertTrue(reads.size() > 1, "splitPk should produce multiple reader tasks");
            }
            List<Configuration> writes = writerJob.split(reads.size());
            assertEquals(reads.size(), writes.size());
            for (int i = 0; i < reads.size(); i++) {
                transfer(reads.get(i), writes.get(i));
            }
            readerJob.post();
            writerJob.post();
        } finally {
            writerJob.destroy();
            readerJob.destroy();
        }
    }

    private static void transfer(Configuration read, Configuration write) {
        Queue<Record> records = new ArrayDeque<>();
        RecordSender sender = mock(RecordSender.class);
        when(sender.createRecord()).thenAnswer(call -> newRecord());
        doAnswer(call -> records.add(call.getArgument(0, Record.class))).when(sender).sendToWriter(any(Record.class));
        RecordReceiver receiver = mock(RecordReceiver.class);
        when(receiver.getFromReader()).thenAnswer(call -> records.poll());

        PolarDBOReader.Task reader = new PolarDBOReader.Task();
        reader.setPluginJobConf(read);
        reader.setTaskPluginCollector(FAIL_ON_DIRTY_RECORD);
        PolarDBOWriter.Task writer = new PolarDBOWriter.Task();
        writer.setPluginJobConf(write);
        writer.setTaskPluginCollector(FAIL_ON_DIRTY_RECORD);
        reader.init();
        writer.init();
        try {
            writer.prepare();
            reader.startRead(sender);
            writer.startWrite(receiver);
            reader.post();
            writer.post();
        } finally {
            writer.destroy();
            reader.destroy();
        }
    }

    private static Record newRecord() {
        List<Column> columns = new ArrayList<>();
        Record record = mock(Record.class);
        doAnswer(call -> columns.add(call.getArgument(0, Column.class))).when(record).addColumn(any(Column.class));
        when(record.getColumnNumber()).thenAnswer(call -> columns.size());
        when(record.getColumn(anyInt())).thenAnswer(call -> columns.get(call.getArgument(0, Integer.class)));
        when(record.getMemorySize()).thenAnswer(call -> columns.stream().mapToInt(Column::getByteSize).sum());
        return record;
    }
}
