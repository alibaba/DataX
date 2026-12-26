package com.starrocks.connector.datax.plugin.writer.starrockswriter.manager;

import com.alibaba.datax.common.util.Configuration;
import com.starrocks.connector.datax.plugin.writer.starrockswriter.StarRocksWriterOptions;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StarRocksStreamLoadFailFastTest {

    private HttpServer server;

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    private StarRocksWriterOptions jsonOptions(String hostPort, long maxBatchSize) {
        Configuration cfg = Configuration.newDefault();
        cfg.set("username", "root");
        cfg.set("password", "");
        cfg.set("database", "db");
        cfg.set("table", "tbl");
        cfg.set("column", Arrays.asList("id", "name"));
        cfg.set("loadUrl", Collections.singletonList(hostPort));
        cfg.set("maxBatchRows", 1000);
        cfg.set("maxBatchSize", maxBatchSize);
        cfg.set("flushInterval", 60000L);
        cfg.set("loadProps", Collections.singletonMap("format", "json"));
        return new StarRocksWriterOptions(cfg);
    }

    private static byte[] readAll(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[4096];
        int n;
        while ((n = in.read(buf)) >= 0) {
            out.write(buf, 0, n);
        }
        return out.toByteArray();
    }

    private static void send(HttpExchange ex, int code, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.sendResponseHeaders(code, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    @Test
    void jsonBatchNeverExceedsMaxBatchSizeIncludingWrapperAndHandles307Redirect() throws Exception {
        List<String> payloads = new CopyOnWriteArrayList<>();
        AtomicInteger redirectHits = new AtomicInteger();

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/api/db/tbl/_stream_load", ex -> {
            redirectHits.incrementAndGet();
            ex.getResponseHeaders().add("Location", "http://127.0.0.1:" + port + "/be/stream_load");
            readAll(ex.getRequestBody());
            send(ex, 307, "");
        });
        server.createContext("/be/stream_load", ex -> {
            byte[] body = readAll(ex.getRequestBody());
            payloads.add(new String(body, StandardCharsets.UTF_8));
            send(ex, 200, "{\"Status\":\"Success\",\"Message\":\"OK\"}");
        });
        server.start();

        // Each row is 19 bytes: {"id":1,"name":"a"}
        // Wrapper for 1 row = 2 + 19 = 21 bytes; 2 rows = 2 + 19 + 1 + 19 = 41 bytes (> 40!).
        long maxBatchSize = 40L;
        StarRocksWriterManager manager = new StarRocksWriterManager(jsonOptions("127.0.0.1:" + port, maxBatchSize));
        manager.writeRecord("{\"id\":1,\"name\":\"a\"}");
        manager.writeRecord("{\"id\":2,\"name\":\"b\"}");
        manager.writeRecord("{\"id\":3,\"name\":\"c\"}");
        manager.close();

        assertEquals(3, payloads.size());
        assertEquals(3, redirectHits.get());
        for (String payload : payloads) {
            assertTrue(payload.getBytes(StandardCharsets.UTF_8).length <= maxBatchSize,
                    "payload exceeded maxBatchSize: " + payload);
            assertTrue(payload.startsWith("[") && payload.endsWith("]"));
        }
        assertEquals(Arrays.asList(
                "[{\"id\":1,\"name\":\"a\"}]",
                "[{\"id\":2,\"name\":\"b\"}]",
                "[{\"id\":3,\"name\":\"c\"}]"), payloads);
    }

    @Test
    void csvBatchNeverExceedsMaxBatchSizeIncludingRowDelimiter() throws Exception {
        List<String> payloads = new CopyOnWriteArrayList<>();

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/api/db/tbl/_stream_load", ex -> {
            byte[] body = readAll(ex.getRequestBody());
            payloads.add(new String(body, StandardCharsets.UTF_8));
            send(ex, 200, "{\"Status\":\"Success\",\"Message\":\"OK\"}");
        });
        server.start();

        Configuration cfg = Configuration.newDefault();
        cfg.set("username", "root");
        cfg.set("password", "");
        cfg.set("database", "db");
        cfg.set("table", "tbl");
        cfg.set("column", Arrays.asList("id", "name"));
        cfg.set("loadUrl", Collections.singletonList("127.0.0.1:" + port));
        cfg.set("maxBatchRows", 1000);
        // Each row is 7 bytes ("1\talice") + 1-byte delimiter ("\u0002") = 8 bytes; 2 rows = 16 bytes (> 15).
        cfg.set("maxBatchSize", 15L);
        cfg.set("flushInterval", 60000L);
        cfg.set("loadProps", Collections.singletonMap("row_delimiter", "\\x02"));

        StarRocksWriterManager manager = new StarRocksWriterManager(new StarRocksWriterOptions(cfg));
        manager.writeRecord("1\talice");
        manager.writeRecord("2\tbobby");
        manager.close();

        assertEquals(Arrays.asList("1\talice\u0002", "2\tbobby\u0002"), payloads);
    }

    @Test
    void nonRetryableJsonSizeErrorFailsFastWithoutRetry() throws Exception {
        AtomicInteger hits = new AtomicInteger();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/api/db/tbl/_stream_load", ex -> {
            hits.incrementAndGet();
            readAll(ex.getRequestBody());
            send(ex, 200, "{\"Status\":\"Fail\",\"Message\":\"The size of this batch exceed the max size [104857600] of json type data\"}");
        });
        server.start();

        StarRocksWriterManager manager = new StarRocksWriterManager(jsonOptions("127.0.0.1:" + port, 1024L));
        manager.writeRecord("{\"id\":1,\"name\":\"a\"}");
        RuntimeException ex = assertThrows(RuntimeException.class, manager::close);
        assertTrue(ex.getMessage().contains("Writing records to StarRocks failed"));
        assertEquals(1, hits.get(), "Non-retryable failure must not be retried");
    }

    @Test
    void queuedBatchesAbortAfterNonRetryableFailure() throws Exception {
        AtomicInteger hits = new AtomicInteger();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/api/db/tbl/_stream_load", ex -> {
            hits.incrementAndGet();
            readAll(ex.getRequestBody());
            send(ex, 200, "{\"Status\":\"Fail\",\"Message\":\"parse error. The value is array type in json document stream, you can set strip_outer_array=true\"}");
        });
        server.start();

        Configuration cfg = Configuration.newDefault();
        cfg.set("username", "root");
        cfg.set("password", "");
        cfg.set("database", "db");
        cfg.set("table", "tbl");
        cfg.set("column", Arrays.asList("id", "name"));
        cfg.set("loadUrl", Collections.singletonList("127.0.0.1:" + port));
        cfg.set("maxBatchRows", 1);
        cfg.set("maxBatchSize", 1024L);
        cfg.set("flushQueueLength", 2);
        cfg.set("flushInterval", 60000L);
        cfg.set("loadProps", Collections.singletonMap("format", "json"));

        StarRocksWriterManager manager = new StarRocksWriterManager(new StarRocksWriterOptions(cfg));
        assertThrows(Exception.class, () -> {
            for (int i = 0; i < 4; i++) {
                manager.writeRecord("{\"id\":" + i + ",\"name\":\"a\"}");
                Thread.sleep(50);
            }
            manager.close();
        });
        assertEquals(1, hits.get(), "Subsequent queued batches must abort after a non-retryable failure");
    }

    @Test
    void transientFailureStillRetriesAndSucceeds() throws Exception {
        AtomicInteger hits = new AtomicInteger();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/api/db/tbl/_stream_load", ex -> {
            int attempt = hits.incrementAndGet();
            readAll(ex.getRequestBody());
            if (attempt == 1) {
                send(ex, 500, "temporary backend error");
            } else {
                send(ex, 200, "{\"Status\":\"Success\",\"Message\":\"OK\"}");
            }
        });
        server.start();

        StarRocksWriterManager manager = new StarRocksWriterManager(jsonOptions("127.0.0.1:" + port, 1024L));
        manager.writeRecord("{\"id\":1,\"name\":\"a\"}");
        manager.close();
        assertEquals(2, hits.get());
    }

    @Test
    void retryabilityClassificationCoversDeterministicAndTransientErrors() {
        assertFalse(StarRocksStreamLoadVisitor.isRetryableFailure(401, "unauthorized"));
        assertFalse(StarRocksStreamLoadVisitor.isRetryableFailure(403, "forbidden"));
        assertFalse(StarRocksStreamLoadVisitor.isRetryableFailure(404, "not found"));
        assertFalse(StarRocksStreamLoadVisitor.isRetryableFailure(413, "payload too large"));
        assertFalse(StarRocksStreamLoadVisitor.isRetryableFailure(200, "The size of this batch exceed the max size [104857600]"));
        assertFalse(StarRocksStreamLoadVisitor.isRetryableFailure(200, "parse error. The value is array type in json document stream, you can set strip_outer_array=true to parse each element of the array as individual rows"));
        assertFalse(StarRocksStreamLoadVisitor.isRetryableFailure(200, "[DATA_QUALITY_ERROR]too many filtered rows"));
        assertFalse(StarRocksStreamLoadVisitor.isRetryableFailure(200, "Access denied for user"));
        assertFalse(StarRocksStreamLoadVisitor.isRetryableFailure(200, "Unknown table 't'"));
        assertFalse(StarRocksStreamLoadVisitor.isRetryableFailure(200, "Unknown database 'd'"));
        assertFalse(StarRocksStreamLoadVisitor.isRetryableFailure(200, "Table 't' does not exist"));
        assertTrue(StarRocksStreamLoadVisitor.isRetryableFailure(500, "temporary backend error"));
        assertTrue(StarRocksStreamLoadVisitor.isRetryableFailure(200, "timeout waiting for publish"));
        assertTrue(StarRocksStreamLoadVisitor.isRetryableFailure(200, ""));
    }
}
