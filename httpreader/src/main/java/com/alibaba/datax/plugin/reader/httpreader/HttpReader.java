package com.alibaba.datax.plugin.reader.httpreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;

import java.io.UnsupportedEncodingException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static com.alibaba.datax.plugin.reader.httpreader.HttpReaderErrorCode.CONFIG;
import static com.alibaba.datax.plugin.reader.httpreader.HttpReaderErrorCode.RESPONSE;

public class HttpReader extends Reader {
    public static class Job extends Reader.Job {
        @Override
        public void init() {
            new HttpReader(getPluginJobConf());
        }

        @Override
        public void preCheck() {
            init();
        }

        @Override
        public List<Configuration> split(int adviceNumber) {
            // A single cursor chain cannot be divided safely across channels.
            return Collections.singletonList(getPluginJobConf().clone());
        }

        @Override
        public void destroy() {
        }
    }

    public static class Task extends Reader.Task {
        private HttpReader reader;

        @Override
        public void init() {
            reader = new HttpReader(getPluginJobConf());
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

    private final HttpPageClient client;
    private final List<JsonColumn> columns = new ArrayList<>();
    private final String[] recordsPath;
    private final String url;
    private final String pageParam;
    private final String sizeParam;
    private final String cursorParam;
    private final String[] nextCursorPath;
    private final int startPage;
    private final int pageSize;
    private final int maxPages;

    private HttpReader(Configuration config) {
        client = new HttpPageClient(config);
        url = config.getString("url", "");
        Set<String> parameters = queryParameters(url);
        recordsPath = JsonColumn.path(config.getString("recordsPath"));
        List<Configuration> configured = config.getListConfiguration("column");
        if (configured == null || configured.isEmpty()) {
            throw CONFIG.error("column must be a non-empty array");
        }
        for (Configuration column : configured) {
            columns.add(new JsonColumn(column));
        }

        pageParam = parameter(config, "pageParam", parameters);
        sizeParam = parameter(config, "sizeParam", parameters);
        cursorParam = parameter(config, "cursorParam", parameters);
        nextCursorPath = JsonColumn.path(config.getString("pagination.nextCursorPath"));
        startPage = config.getInt("pagination.startPage", 1);
        pageSize = HttpPageClient.positive(config, "pagination.pageSize", 100);
        maxPages = HttpPageClient.positive(config, "pagination.maxPages", 10000);
        if (config.get("pagination") != null && (pageParam == null) == (cursorParam == null)) {
            throw CONFIG.error("pagination requires exactly one of pageParam and cursorParam");
        }
        if (startPage < 0 || (pageParam == null && config.get("pagination.startPage") != null)) {
            throw CONFIG.error("startPage requires pageParam and a non-negative integer");
        }
        if ((nextCursorPath.length > 0) != (cursorParam != null)) {
            throw CONFIG.error("cursorParam and nextCursorPath must be specified together");
        }
        if ((sizeParam != null) != (config.get("pagination.pageSize") != null)) {
            throw CONFIG.error("sizeParam and pageSize must be specified together");
        }
    }

    private static Set<String> queryParameters(String url) {
        Set<String> names = new HashSet<>();
        try {
            URI uri = new URI(url);
            if (uri.getHost() == null || uri.getUserInfo() != null || uri.getFragment() != null
                    || !("https".equalsIgnoreCase(uri.getScheme()) || "http".equalsIgnoreCase(uri.getScheme()))) {
                throw CONFIG.error("Expected an HTTP(S) URL without user info or fragment");
            }
            if (uri.getRawQuery() != null) {
                for (String pair : uri.getRawQuery().split("&")) {
                    names.add(URLDecoder.decode(pair.split("=", 2)[0], "UTF-8"));
                }
            }
            return names;
        } catch (URISyntaxException | UnsupportedEncodingException e) {
            throw CONFIG.error("Invalid URL");
        }
    }

    private static String parameter(Configuration config, String key, Set<String> names) {
        String name = config.getString("pagination." + key);
        if (name != null && (!name.matches("[a-zA-Z0-9_.-]+") || !names.add(name))) {
            throw CONFIG.error("Duplicate or invalid pagination parameter " + key);
        }
        return name;
    }

    private String pageUrl(long page, String cursor) {
        StringBuilder query = new StringBuilder(url);
        char separator = url.contains("?") ? '&' : '?';
        if (pageParam != null) {
            query.append(separator).append(pageParam).append('=').append(page);
            separator = '&';
        } else if (cursor != null) {
            try {
                query.append(separator).append(cursorParam).append('=').append(URLEncoder.encode(cursor, "UTF-8"));
                separator = '&';
            } catch (UnsupportedEncodingException e) {
                throw new IllegalStateException(e);
            }
        }
        if (sizeParam != null) {
            query.append(separator).append(sizeParam).append('=').append(pageSize);
        }
        return query.toString();
    }

    private void read(RecordSender sender) {
        Set<String> seen = new HashSet<>();
        String cursor = null;
        for (int i = 0; i < maxPages; i++) {
            Object page = client.get(pageUrl((long) startPage + i, cursor));
            if (page == null) {
                return; // HTTP 204
            }
            Object records = JsonColumn.lookup(page, recordsPath);
            if (!(records instanceof JSONArray)) {
                throw RESPONSE.error("recordsPath must select a JSON array");
            }
            if (cursorParam != null) {
                Object next = JsonColumn.lookup(page, nextCursorPath);
                if (next != null && !(next instanceof String || next instanceof Number)) {
                    throw RESPONSE.error("Expected a string or numeric cursor");
                }
                cursor = next == null ? null : next.toString();
                if (cursor != null && !cursor.isEmpty() && !seen.add(cursor)) {
                    throw RESPONSE.error("Repeated pagination cursor");
                }
            }
            JSONArray rows = (JSONArray) records;
            for (Object row : rows) {
                HttpPageClient.checkInterrupted();
                if (!(row instanceof JSONObject)) {
                    throw RESPONSE.error("Each array entry must be an object");
                }
                Record record = sender.createRecord();
                for (JsonColumn column : columns) {
                    record.addColumn(column.read((JSONObject) row));
                }
                sender.sendToWriter(record);
            }
            if (pageParam != null ? rows.isEmpty() : cursor == null || cursor.isEmpty()) {
                return;
            }
        }
        throw RESPONSE.error("Reached maxPages before the end of the result");
    }
}
