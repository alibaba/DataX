package com.alibaba.datax.plugin.reader.elasticsearchreader;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.alibaba.datax.plugin.reader.elasticsearchreader.ElasticsearchReaderErrorCode.CONFIG;
import static com.alibaba.datax.plugin.reader.elasticsearchreader.ElasticsearchReaderErrorCode.REQUEST;
import static com.alibaba.datax.plugin.reader.elasticsearchreader.ElasticsearchReaderErrorCode.RESPONSE;

public class ElasticsearchReader extends Reader {
    private static final Logger LOG = LoggerFactory.getLogger(ElasticsearchReader.class);

    public static class Job extends Reader.Job {
        private int slices;

        @Override
        public void init() {
            slices = new ElasticsearchReader(getPluginJobConf()).slices;
        }

        @Override
        public void preCheck() {
            init();
        }

        @Override
        public List<Configuration> split(int adviceNumber) {
            List<Configuration> tasks = new ArrayList<>();
            for (int id = 0; id < slices; id++) {
                Configuration split = getPluginJobConf().clone();
                split.set("sliceId", id);
                tasks.add(split);
            }
            return tasks;
        }

        @Override
        public void destroy() {
        }
    }

    public static class Task extends Reader.Task {
        private ElasticsearchReader reader;

        @Override
        public void init() {
            reader = new ElasticsearchReader(getPluginJobConf());
        }

        @Override
        public void startRead(RecordSender sender) {
            reader.read(sender);
        }

        @Override
        public void destroy() {
            reader = null;
        }
    }

    private final ScrollClient client;
    private final String index;
    private final int slices;
    private final String scroll;
    private final JSONObject search = new JSONObject();
    private final List<String[]> columns = new ArrayList<>();

    private ElasticsearchReader(Configuration config) {
        client = new ScrollClient(config);
        index = config.getString("index", "");
        if (!index.matches("[a-z0-9.][a-z0-9._-]*") || ".".equals(index) || "..".equals(index)) {
            throw CONFIG.error("Specify one index or alias");
        }
        scroll = config.getString("scroll", "2m");
        if (!scroll.matches("[1-9][0-9]*[smh]")) {
            throw CONFIG.error("Expected a positive scroll duration, e.g. 2m");
        }
        int size = ScrollClient.positive(config, "batchSize", 500);
        slices = ScrollClient.positive(config, "slices", 1);
        int id = config.getInt("sliceId", 0);
        if (size > 10000 || slices > 1024 || id < 0 || id >= slices) {
            throw CONFIG.error("Invalid batchSize (1..10000) or slice (1..1024 slices)");
        }
        if (slices > 1) {
            JSONObject slice = new JSONObject();
            slice.put("id", id);
            slice.put("max", slices);
            search.put("slice", slice);
        }
        search.put("size", size);
        search.put("sort", Collections.singletonList("_doc"));
        if (config.get("query") != null) {
            if (!(config.get("query") instanceof Map)) {
                throw CONFIG.error("query must be an Elasticsearch query object");
            }
            search.put("query", config.getMap("query"));
        }
        List<String> fields = config.getList("column", String.class);
        if (fields == null || fields.isEmpty()) {
            throw CONFIG.error("column must be a non-empty array of field paths");
        }
        for (String field : fields) {
            if (field == null || field.trim().isEmpty() || field.startsWith(".")
                    || field.endsWith(".") || field.contains("..")) {
                throw CONFIG.error("Invalid column path");
            }
            columns.add(field.split("\\."));
        }
    }

    private void read(RecordSender sender) {
        String scrollId = null;
        try {
            checkInterrupted();
            JSONObject page = client.request("POST", "/" + index + "/_search?scroll=" + scroll
                    + "&allow_partial_search_results=false", search);
            while (true) {
                // The ID may change on any page, including a partial or empty final response.
                String nextId = page.getString("_scroll_id");
                if (nextId != null && !nextId.isEmpty()) {
                    scrollId = nextId;
                }
                JSONArray hits = hits(page);
                if (hits.isEmpty()) {
                    return;
                }
                if (nextId == null || nextId.isEmpty()) {
                    throw RESPONSE.error("Missing scroll ID");
                }
                for (Object hit : hits) {
                    checkInterrupted();
                    if (!(hit instanceof JSONObject)) {
                        throw RESPONSE.error("Expected a search hit");
                    }
                    emit((JSONObject) hit, sender);
                }
                checkInterrupted();
                JSONObject next = new JSONObject();
                next.put("scroll_id", scrollId);
                next.put("scroll", scroll);
                page = client.request("POST", "/_search/scroll", next);
            }
        } finally {
            if (scrollId != null) {
                JSONObject clear = new JSONObject();
                clear.put("scroll_id", Collections.singletonList(scrollId));
                try {
                    client.request("DELETE", "/_search/scroll", clear);
                } catch (RuntimeException e) {
                    // Do not expose the scroll ID or replace a read/write failure with a cleanup error.
                    LOG.warn("Could not clear Elasticsearch scroll. It will expire after {}", scroll);
                }
            }
        }
    }

    private static JSONArray hits(JSONObject page) {
        if (!Boolean.FALSE.equals(page.get("timed_out")) || !(page.get("_shards") instanceof JSONObject)
                || !Integer.valueOf(0).equals(page.getJSONObject("_shards").get("failed"))) {
            throw RESPONSE.error("Incomplete search response, timeout or failed shards");
        }
        if (!(page.get("hits") instanceof JSONObject)
                || !(page.getJSONObject("hits").get("hits") instanceof JSONArray)) {
            throw RESPONSE.error("Expected hits.hits array");
        }
        return page.getJSONObject("hits").getJSONArray("hits");
    }

    private static void checkInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw REQUEST.error("Elasticsearch read interrupted");
        }
    }

    private void emit(JSONObject hit, RecordSender sender) {
        if (!(hit.get("_source") instanceof JSONObject)) {
            throw RESPONSE.error("Reading documents requires _source");
        }
        JSONObject source = hit.getJSONObject("_source");
        Record record = sender.createRecord();
        for (String[] path : columns) {
            Object value = source;
            if (path.length == 1 && ("_id".equals(path[0]) || "_index".equals(path[0]))) {
                value = hit.get(path[0]);
            } else if (path.length != 1 || !"_source".equals(path[0])) {
                for (String key : path) {
                    if (value == null) {
                        break;
                    }
                    if (!(value instanceof JSONObject)) {
                        throw RESPONSE.error("Expected an object at " + key);
                    }
                    value = ((JSONObject) value).get(key);
                }
            }
            record.addColumn(column(value));
        }
        sender.sendToWriter(record);
    }

    private static Column column(Object value) {
        if (value instanceof Boolean) {
            return new BoolColumn((Boolean) value);
        }
        if (value instanceof Integer || value instanceof Long || value instanceof BigInteger) {
            return new LongColumn(value.toString());
        }
        if (value instanceof Number) {
            return new DoubleColumn(new BigDecimal(value.toString()));
        }
        return new StringColumn(value == null ? null : value.toString());
    }
}
