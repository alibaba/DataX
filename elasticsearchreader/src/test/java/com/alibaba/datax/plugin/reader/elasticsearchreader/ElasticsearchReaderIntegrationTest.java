package com.alibaba.datax.plugin.reader.elasticsearchreader;

import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers(disabledWithoutDocker = true)
class ElasticsearchReaderIntegrationTest {
    @Container
    static final GenericContainer<?> ES = new GenericContainer<>("elasticsearch:8.11.0")
            .withEnv("discovery.type", "single-node")
            .withEnv("ES_JAVA_OPTS", "-Xms512m -Xmx512m")
            .withEnv("xpack.security.enabled", "false")
            .withEnv("xpack.ml.enabled", "false")
            .withEnv("ingest.geoip.downloader.enabled", "false")
            .withExposedPorts(9200)
            .waitingFor(Wait.forHttp("/_cluster/health").forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(3));

    private static String endpoint() {
        return "http://" + ES.getHost() + ":" + ES.getMappedPort(9200);
    }

    private static JSONObject request(String path, String bulk) throws Exception {
        HttpURLConnection connection = (HttpURLConnection) new URL(endpoint() + path).openConnection();
        try {
            connection.setConnectTimeout(10000);
            connection.setReadTimeout(60000);
            if (bulk != null) {
                connection.setDoOutput(true);
                connection.setRequestProperty("Content-Type", "application/x-ndjson");
                try (OutputStream out = connection.getOutputStream()) {
                    out.write(bulk.getBytes(StandardCharsets.UTF_8));
                }
            }
            try (InputStream in = connection.getInputStream()) {
                return JSON.parseObject(in, JSONObject.class);
            }
        } finally {
            connection.disconnect();
        }
    }

    @BeforeAll
    static void indexDocuments() throws Exception {
        StringBuilder bulk = new StringBuilder();
        for (int i = 0; i < 151; i++) {
            bulk.append("{\"index\":{\"_id\":\"").append(i).append("\"}}\n");
            bulk.append("{\"paid\":").append(i % 2 == 0)
                    .append(",\"user\":{\"id\":").append(i).append("}}\n");
        }
        assertFalse(request("/orders/_bulk?refresh=true", bulk.toString()).getBooleanValue("errors"));
    }

    @Test
    void slicedScrollReturnsEveryMatchingDocumentExactlyOnceAndReleasesContexts() throws Exception {
        Configuration config = Configuration.newDefault();
        config.set("endpoint", endpoint());
        config.set("index", "orders");
        config.set("batchSize", 7);
        config.set("slices", 3);
        config.set("query.term.paid", true);
        config.set("column", Arrays.asList("_id", "user.id", "paid"));
        ElasticsearchReader.Job job = new ElasticsearchReader.Job();
        job.setPluginJobConf(config);
        job.init();
        Set<String> ids = new HashSet<>();
        List<Configuration> splits = job.split(3);
        assertEquals(3, splits.size());
        for (Configuration split : splits) {
            ElasticsearchReader.Task task = new ElasticsearchReader.Task();
            task.setPluginJobConf(split);
            task.init();
            CollectingRecordSender sender = new CollectingRecordSender();
            try {
                task.startRead(sender);
            } finally {
                task.destroy();
            }
            for (List<String> row : sender.getRows()) {
                assertTrue(ids.add(row.get(0)), "duplicate " + row.get(0));
                assertEquals(row.get(0), row.get(1));
                assertEquals("true", row.get(2));
            }
        }
        job.destroy();
        assertEquals(76, ids.size());
        for (int i = 0; i < 151; i += 2) {
            assertTrue(ids.contains(String.valueOf(i)), "missing " + i);
        }
        JSONObject nodes = request("/_nodes/stats/indices/search", null).getJSONObject("nodes");
        assertFalse(nodes.isEmpty());
        for (String node : nodes.keySet()) {
            JSONObject stats = nodes.getJSONObject(node).getJSONObject("indices").getJSONObject("search");
            assertEquals(0L, stats.getLong("open_contexts").longValue());
        }
    }
}
