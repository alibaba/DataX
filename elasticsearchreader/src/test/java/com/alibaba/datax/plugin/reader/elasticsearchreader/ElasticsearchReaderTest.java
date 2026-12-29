package com.alibaba.datax.plugin.reader.elasticsearchreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class ElasticsearchReaderTest {
    private static final String HIT = "{\"_id\":\"a\",\"_index\":\"orders\","
            + "\"_source\":{\"customer\":{\"id\":9007199254740993},\"paid\":true,\"amount\":12.25,\"tags\":[1,2]}}";
    private final Queue<String> pages = new ConcurrentLinkedQueue<>();
    private final List<String> requests = new CopyOnWriteArrayList<>();
    private final List<String> auth = new CopyOnWriteArrayList<>();
    private final List<JSONObject> bodies = new CopyOnWriteArrayList<>();
    private final CollectingRecordSender sender = new CollectingRecordSender();
    private int clearStatus = 200;
    private HttpServer server;
    private Reader.Job job;
    private Reader.Task task;
    private Configuration config;

    @BeforeEach
    void setUp() throws Exception {
        String name;
        try (InputStream in = getClass().getResourceAsStream("/plugin.json")) {
            Map<?, ?> descriptor = JSON.parseObject(in, Map.class);
            name = descriptor.get("class").toString();
        }
        job = (Reader.Job) Class.forName(name + "$Job").newInstance();
        task = (Reader.Task) Class.forName(name + "$Task").newInstance();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
            auth.add(exchange.getRequestHeaders().getFirst("Authorization"));
            bodies.add(JSON.parseObject(exchange.getRequestBody(), JSONObject.class));
            boolean clear = "DELETE".equals(exchange.getRequestMethod());
            String response = clear ? "{\"succeeded\":true}" : pages.poll();
            int status = clear ? clearStatus : response == null ? 503 : 200;
            byte[] data = (response == null ? "sensitive response" : response).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, data.length);
            try {
                exchange.getResponseBody().write(data);
            } finally {
                exchange.close();
            }
        });
        server.start();
        config = Configuration.newDefault();
        config.set("endpoint", "http://127.0.0.1:" + server.getAddress().getPort() + "/");
        config.set("index", "orders");
        config.set("column", Arrays.asList("_id", "_index", "customer.id", "paid", "amount", "tags", "missing"));
        job.setPluginJobConf(config);
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    private String page(String id, String hits) {
        return "{\"_scroll_id\":\"" + id + "\",\"timed_out\":false,\"_shards\":{\"failed\":0},"
                + "\"hits\":{\"hits\":[" + hits + "]}}";
    }

    private void run(Configuration split) {
        task.setPluginJobConf(split);
        task.init();
        try {
            task.startRead(sender);
        } finally {
            task.destroy();
        }
    }

    private void read() {
        job.init();
        List<Configuration> splits = job.split(8);
        assertEquals(1, splits.size());
        run(splits.get(0));
    }

    private void assertCleared(String id) {
        assertEquals("DELETE /_search/scroll", requests.get(requests.size() - 1));
        assertEquals(id, bodies.get(bodies.size() - 1).getJSONArray("scroll_id").getString(0));
    }

    @Test
    void forwardsQueryAndUsesNewestScrollIdOnEveryRequest() {
        config.set("username", "user");
        config.set("password", "pass");
        config.set("query.term.status", "paid");
        config.set("batchSize", 7);
        config.set("scroll", "3m");
        pages.add(page("one", HIT));
        pages.add(page("two", HIT.replace("\"a\"", "\"b\"")));
        pages.add(page("three", ""));
        read();
        assertEquals(Arrays.asList("a", "orders", "9007199254740993", "true", "12.25", "[1,2]", null),
                sender.getRows().get(0));
        assertEquals(2, sender.getRows().size());
        assertEquals("b", sender.getRows().get(1).get(0));
        assertEquals(Column.Type.LONG, sender.getRecords().get(0).getColumn(2).getType());
        assertEquals(Column.Type.BOOL, sender.getRecords().get(0).getColumn(3).getType());
        assertEquals(Column.Type.DOUBLE, sender.getRecords().get(0).getColumn(4).getType());
        assertEquals(4, requests.size());
        assertTrue(requests.get(0).startsWith("POST /orders/_search?scroll=3m"));
        assertEquals(7, bodies.get(0).getIntValue("size"));
        assertEquals("paid", bodies.get(0).getJSONObject("query").getJSONObject("term").getString("status"));
        assertFalse(bodies.get(0).containsKey("slice"));
        assertEquals("POST /_search/scroll", requests.get(1));
        assertEquals("one", bodies.get(1).getString("scroll_id"));
        assertEquals("two", bodies.get(2).getString("scroll_id"));
        assertCleared("three");
        for (String header : auth) {
            assertEquals("Basic dXNlcjpwYXNz", header);
        }
    }

    @Test
    void parallelSlicesAreDisjointAndDoNotMutateTheJob() {
        config.set("slices", 3);
        job.init();
        List<Configuration> splits = job.split(8);
        assertEquals(3, splits.size());
        for (int i = 0; i < 3; i++) {
            pages.add(page("end" + i, ""));
            run(splits.get(i));
            JSONObject slice = bodies.get(2 * i).getJSONObject("slice");
            assertEquals(i, slice.getIntValue("id"));
            assertEquals(3, slice.getIntValue("max"));
            assertCleared("end" + i);
        }
        assertNull(config.get("sliceId"));
    }

    @Test
    void aScrollIdCanRemainUnchangedAcrossPages() {
        config.set("column", Arrays.asList("_source"));
        pages.add(page("same", HIT));
        pages.add(page("same", ""));
        read();
        assertTrue(JSON.parseObject(sender.getRows().get(0).get(0)).getBooleanValue("paid"));
        assertCleared("same");
    }

    @ParameterizedTest
    @ValueSource(strings = {"timeout", "failedShard", "missingHits", "missingSource"})
    void partialResultsFailAndStillReleaseTheContext(String problem) {
        String bad = page("latest", HIT);
        switch (problem) {
            case "timeout": bad = bad.replace("false", "true"); break;
            case "failedShard": bad = bad.replace("\"failed\":0", "\"failed\":1"); break;
            case "missingHits": bad = bad.replace("\"hits\"", "\"unknown\""); break;
            case "missingSource": bad = bad.replace("_source", "ignored"); break;
        }
        pages.add(bad);
        assertThrows(DataXException.class, this::read);
        assertTrue(sender.getRows().isEmpty());
        assertCleared("latest");
    }

    @Test
    void downstreamFailureReleasesTheScrollWithoutReplacingTheCause() {
        pages.add(page("active", HIT));
        IllegalStateException failure = new IllegalStateException("writer stopped");
        job.init();
        task.setPluginJobConf(job.split(1).get(0));
        task.init();
        RecordSender stopped = new RecordSender() {
            public Record createRecord() { return sender.createRecord(); }
            public void sendToWriter(Record record) { throw failure; }
            public void flush() { }
            public void terminate() { }
            public void shutdown() { }
        };
        try {
            assertSame(failure, assertThrows(IllegalStateException.class, () -> task.startRead(stopped)));
            assertCleared("active");
        } finally {
            task.destroy();
        }
    }

    @Test
    void missingScrollIdCannotSilentlyTruncateANonemptyPage() {
        pages.add(page("", HIT));
        assertThrows(DataXException.class, this::read);
        assertTrue(sender.getRows().isEmpty());
        assertEquals(1, requests.size());
    }

    @Test
    void oversizedResponseFailsBeforeEmittingAnyRows() {
        config.set("maxResponseBytes", 64);
        pages.add(page("one", HIT));
        assertThrows(DataXException.class, this::read);
        assertTrue(sender.getRows().isEmpty());
        assertEquals(1, requests.size());
    }

    @Test
    void doesNotRetryAmbiguousScrollOrMaskTheFailureOnCleanup() {
        pages.add(page("sensitive-id", HIT));
        clearStatus = 500;
        DataXException error = assertThrows(DataXException.class, this::read);
        assertTrue(error.getMessage().contains("503"));
        assertFalse(error.getMessage().contains("sensitive"));
        assertEquals(3, requests.size());
        assertCleared("sensitive-id");
    }

    @ParameterizedTest
    @ValueSource(strings = {"../orders", "orders?size=1", "orders/_doc", "*", ""})
    void rejectsNonIndexPaths(String index) {
        config.set("index", index);
        assertThrows(DataXException.class, job::init);
        assertTrue(requests.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"slices", "batchSize", "connectTimeoutMs", "readTimeoutMs", "maxResponseBytes"})
    void rejectsNonPositiveLimits(String key) {
        config.set(key, 0);
        assertThrows(DataXException.class, job::init);
    }

    @Test
    void rejectsIncompleteCredentials() {
        config.set("username", "user");
        assertThrows(DataXException.class, job::init);
    }
}
