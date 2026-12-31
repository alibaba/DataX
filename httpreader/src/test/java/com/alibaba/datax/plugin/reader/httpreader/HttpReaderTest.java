package com.alibaba.datax.plugin.reader.httpreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson2.JSON;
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
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class HttpReaderTest {
    private HttpServer server;
    private final List<String> requests = new CopyOnWriteArrayList<>();
    private final Queue<String> replies = new ConcurrentLinkedQueue<>();
    private final CollectingRecordSender sender = new CollectingRecordSender();
    private Configuration config;
    private Reader.Job job;
    private Reader.Task task;

    @BeforeEach
    void setUp() throws Exception {
        // Exercise the same plugin entry points as the engine, including the descriptor.
        String name;
        try (InputStream in = getClass().getResourceAsStream("/plugin.json")) {
            java.util.Map<?, ?> descriptor = JSON.parseObject(in, java.util.Map.class);
            name = descriptor.get("class").toString();
        }
        job = (Reader.Job) Class.forName(name + "$Job").newInstance();
        task = (Reader.Task) Class.forName(name + "$Task").newInstance();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/items", exchange -> {
            requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
            String reply = replies.poll();
            if (reply == null) {
                reply = "400 unexpected request";
            }
            int status = Integer.parseInt(reply.substring(0, 3));
            if (status == 302) {
                exchange.getResponseHeaders().set("Location", "/items?redirected");
            }
            byte[] bytes = reply.substring(4).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, status == 204 ? -1 : bytes.length);
            try {
                if (status != 204) {
                    exchange.getResponseBody().write(bytes);
                }
            } finally {
                exchange.close();
            }
        });
        server.start();
        config = Configuration.from("{\"column\":[{\"name\":\"id\",\"type\":\"long\"}]}");
        config.set("url", "http://127.0.0.1:" + server.getAddress().getPort() + "/items?state=new");
        config.set("retryTimes", 0);
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    private void read() {
        job.setPluginJobConf(config);
        try {
            job.init();
            List<Configuration> tasks = job.split(8);
            assertEquals(1, tasks.size());
            assertNotSame(config, tasks.get(0));
            task.setPluginJobConf(tasks.get(0));
            task.init();
            task.startRead(sender);
        } finally {
            task.destroy();
            job.destroy();
        }
    }

    @Test
    void rootArrayPreservesTypesNullsAndNestedValues() {
        config.set("column[1].name", "user.name");
        config.set("column[2].name", "active");
        config.set("column[2].type", "bool");
        config.set("column[3].name", "tags");
        config.set("column[4].name", "score");
        config.set("column[4].type", "double");
        replies.add("200 [{\"id\":9007199254740993,\"user\":{\"name\":\"杭州\"},"
                + "\"active\":true,\"tags\":[1,2],\"score\":-1.25},{\"id\":null}]");
        read();
        assertEquals(Collections.singletonList("GET /items?state=new"), requests);
        assertEquals(Arrays.asList("9007199254740993", "杭州", "true", "[1,2]", "-1.25"), sender.getRows().get(0));
        assertEquals(Arrays.asList(null, null, null, null, null), sender.getRows().get(1));
        assertEquals(Column.Type.LONG, sender.getRecords().get(0).getColumn(0).getType());
        assertEquals(Column.Type.BOOL, sender.getRecords().get(0).getColumn(2).getType());
        assertEquals(Column.Type.DOUBLE, sender.getRecords().get(0).getColumn(4).getType());
    }

    @Test
    void usesEmptyPageRatherThanShortPageAsEnd() {
        config.set("recordsPath", "data.rows");
        config.set("pagination.pageParam", "page");
        config.set("pagination.startPage", 0);
        config.set("pagination.sizeParam", "limit");
        config.set("pagination.pageSize", 10);
        replies.add("200 {\"data\":{\"rows\":[{\"id\":1}]}}");
        replies.add("200 {\"data\":{\"rows\":[{\"id\":2}]}}");
        replies.add("200 {\"data\":{\"rows\":[]}}");
        read();
        assertEquals(Arrays.asList("GET /items?state=new&page=0&limit=10",
                "GET /items?state=new&page=1&limit=10", "GET /items?state=new&page=2&limit=10"), requests);
        assertEquals(Arrays.asList(Collections.singletonList("1"), Collections.singletonList("2")), sender.getRows());
    }

    private void cursor() {
        config.set("recordsPath", "items");
        config.set("pagination.cursorParam", "after");
        config.set("pagination.nextCursorPath", "next");
    }

    @Test
    void encodesOpaqueCursorsAndFollowsEmptyIntermediatePage() {
        cursor();
        replies.add("200 {\"items\":[],\"next\":\"a&b /+=?\"}");
        replies.add("200 {\"items\":[{\"id\":7}],\"next\":null}");
        read();
        assertEquals("GET /items?state=new&after=a%26b+%2F%2B%3D%3F", requests.get(1));
        assertEquals("7", sender.getRows().get(0).get(0));
    }

    @Test
    void rejectsCursorCyclesBeforeEmittingTheRepeatedPage() {
        cursor();
        replies.add("200 {\"items\":[{\"id\":1}],\"next\":\"a\"}");
        replies.add("200 {\"items\":[{\"id\":2}],\"next\":\"b\"}");
        replies.add("200 {\"items\":[{\"id\":1}],\"next\":\"a\"}");
        assertThrows(DataXException.class, this::read);
        assertEquals(3, requests.size());
        assertEquals(2, sender.getRows().size());
    }

    @Test
    void reachingPageLimitIsNotSuccessfulTruncation() {
        config.set("pagination.pageParam", "page");
        config.set("pagination.maxPages", 1);
        replies.add("200 [{\"id\":1}]");
        assertThrows(DataXException.class, this::read);
        assertEquals(1, requests.size());
    }

    @ParameterizedTest
    @ValueSource(ints = {429, 503})
    void retriesOnlyTheFailedPage(int status) {
        config.set("retryTimes", 1);
        config.set("pagination.pageParam", "p");
        replies.add("200 [{\"id\":1}]");
        replies.add(status + " please retry");
        replies.add("200 [{\"id\":2}]");
        replies.add("204 ");
        read();
        assertEquals(4, requests.size());
        assertEquals(requests.get(1), requests.get(2));
        assertEquals(2, sender.getRows().size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"302 redirect", "401 secret", "200 {\"error\":\"secret\"}", "200 not-json",
            "200 [1]", "200 [{\"id\":\"secret\"}]", "200 [{\"id\":1.2}]"})
    void failsClosedWithoutLoggingTheResponseOrFollowingRedirects(String reply) {
        config.set("retryTimes", 1);
        replies.add(reply);
        DataXException error = assertThrows(DataXException.class, this::read);
        assertFalse(error.getMessage().contains("secret"));
        assertEquals(1, requests.size());
        assertTrue(sender.getRows().isEmpty());
    }

    @Test
    void doesNotSendRequestsWhenInterrupted() {
        Thread.currentThread().interrupt();
        try {
            assertThrows(DataXException.class, this::read);
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(requests.isEmpty());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void refusesASecondValueForAnExistingQueryParameter() {
        config.set("pagination.pageParam", "state");
        job.setPluginJobConf(config);
        assertThrows(DataXException.class, job::init);
        assertTrue(requests.isEmpty());
    }

    @Test
    void retriesAreBoundedEvenWhenAnEndpointStaysBusy() {
        config.set("retryTimes", 1);
        replies.add("503 down");
        replies.add("503 down");
        replies.add("200 []");
        assertThrows(DataXException.class, this::read);
        assertEquals(2, requests.size());
    }

    @Test
    void failsWhenTheConfiguredArrayIsMissing() {
        config.set("recordsPath", "items");
        replies.add("200 {\"other\":[]}");
        assertThrows(DataXException.class, this::read);
    }

    @Test
    void boundsResponseBytes() {
        config.set("maxResponseBytes", 4);
        replies.add("200 [{\"id\":12}]");
        assertThrows(DataXException.class, this::read);
        assertEquals(1, requests.size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"url", "column[0].type", "pagination.cursorParam",
            "pagination.sizeParam", "pagination.pageSize", "pagination.pgaeParam", "headerEnv.Authorization"})
    void invalidConfigurationFailsBeforeNetworkIO(String key) {
        config.set(key, "DATAX_MISSING_HTTP_TEST_VALUE_0123");
        job.setPluginJobConf(config);
        assertThrows(DataXException.class, job::init);
        assertTrue(requests.isEmpty());
    }
}
