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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StarRocksStreamLoadVisitorTest {

    private HttpServer server;

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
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
    void streamsMultipleBatchesAcross307RedirectAndReusesClient() throws Exception {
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

        Configuration cfg = Configuration.newDefault();
        cfg.set("username", "root");
        cfg.set("password", "");
        cfg.set("database", "db");
        cfg.set("table", "tbl");
        cfg.set("column", Arrays.asList("id", "name"));
        cfg.set("loadUrl", Collections.singletonList("127.0.0.1:" + port));
        cfg.set("maxBatchRows", 1);
        cfg.set("maxBatchSize", 1024L);
        cfg.set("flushInterval", 60000L);
        cfg.set("loadProps", Collections.singletonMap("format", "json"));

        StarRocksWriterManager manager = new StarRocksWriterManager(new StarRocksWriterOptions(cfg));
        manager.writeRecord("{\"id\":1,\"name\":\"a\"}");
        manager.writeRecord("{\"id\":2,\"name\":\"b\"}");
        manager.close();

        assertEquals(2, redirectHits.get());
        assertEquals(Arrays.asList(
                "[{\"id\":1,\"name\":\"a\"}]",
                "[{\"id\":2,\"name\":\"b\"}]"), payloads);
    }

    @Test
    void streamsCsvWithCustomDelimiterAndExactContentLength() throws Exception {
        List<String> payloads = new CopyOnWriteArrayList<>();
        List<Long> lengths = new CopyOnWriteArrayList<>();

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/api/db/tbl/_stream_load", ex -> {
            String cl = ex.getRequestHeaders().getFirst("Content-Length");
            lengths.add(Long.parseLong(cl));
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
        cfg.set("maxBatchRows", 2);
        cfg.set("maxBatchSize", 1024L);
        cfg.set("flushInterval", 60000L);
        cfg.set("loadProps", Collections.singletonMap("row_delimiter", "\\x02"));

        StarRocksWriterManager manager = new StarRocksWriterManager(new StarRocksWriterOptions(cfg));
        manager.writeRecord("1\talice");
        manager.writeRecord("2\tbob");
        manager.close();

        String expected = "1\talice\u00022\tbob\u0002";
        assertEquals(Collections.singletonList(expected), payloads);
        assertEquals(Collections.singletonList((long) expected.getBytes(StandardCharsets.UTF_8).length), lengths);
    }

    @Test
    void non200StreamLoadResponsePreservesErrorBodyAndHttpCode() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        int port = server.getAddress().getPort();
        server.createContext("/api/db/tbl/_stream_load", ex -> {
            readAll(ex.getRequestBody());
            send(ex, 403, "Access denied for test user");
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
        cfg.set("flushInterval", 60000L);
        cfg.set("loadProps", Collections.singletonMap("format", "json"));

        StarRocksFlushTuple tuple = new StarRocksFlushTuple(
                "lbl-non-200", 19L,
                Collections.singletonList("{\"id\":1,\"name\":\"a\"}".getBytes(StandardCharsets.UTF_8)));
        try (StarRocksStreamLoadVisitor visitor = new StarRocksStreamLoadVisitor(new StarRocksWriterOptions(cfg))) {
            StarRocksStreamLoadFailedException ex = assertThrows(
                    StarRocksStreamLoadFailedException.class, () -> visitor.doStreamLoad(tuple));
            assertTrue(ex.getMessage().contains("Access denied for test user"));
            assertEquals(403, ex.getFailedResponse().get("_httpCode"));
        }
    }
}
