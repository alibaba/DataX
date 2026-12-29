package com.alibaba.datax.plugin.reader.httpreader;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONException;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import static com.alibaba.datax.plugin.reader.httpreader.HttpReaderErrorCode.CONFIG;
import static com.alibaba.datax.plugin.reader.httpreader.HttpReaderErrorCode.REQUEST;
import static com.alibaba.datax.plugin.reader.httpreader.HttpReaderErrorCode.RESPONSE;

final class HttpPageClient {
    private final int connectTimeout;
    private final int readTimeout;
    private final int maxBytes;
    private final int retries;
    private final Map<String, String> headers = new LinkedHashMap<>();

    HttpPageClient(Configuration config) {
        connectTimeout = positive(config, "connectTimeoutMs", 10000);
        readTimeout = positive(config, "readTimeoutMs", 30000);
        maxBytes = positive(config, "maxResponseBytes", 8 * 1024 * 1024);
        retries = config.getInt("retryTimes", 2);
        if (retries < 0 || retries > 5) {
            throw CONFIG.error("retryTimes must be between 0 and 5");
        }
        // Keep credentials out of the job configuration and task splits.
        Map<String, Object> env = config.getMap("headerEnv", Collections.emptyMap());
        for (Map.Entry<String, Object> entry : env.entrySet()) {
            String name = entry.getKey();
            String variable = String.valueOf(entry.getValue());
            if (!name.matches("[A-Za-z0-9_-]+") || !variable.matches("[A-Za-z_][A-Za-z0-9_]*")) {
                throw CONFIG.error("Invalid headerEnv mapping");
            }
            String value = System.getenv(variable);
            if (value == null || value.isEmpty() || value.contains("\r") || value.contains("\n")) {
                throw CONFIG.error("Missing or invalid environment variable for header " + name);
            }
            headers.put(name, value);
        }
    }

    static int positive(Configuration config, String name, int fallback) {
        int value = config.getInt(name, fallback);
        if (value <= 0) {
            throw CONFIG.error(name + " must be positive");
        }
        return value;
    }

    // A retry never replays rows: fetch and parse the entire bounded page before returning it.
    Object get(String url) {
        for (int attempt = 0; ; attempt++) {
            checkInterrupted();
            HttpURLConnection connection = null;
            long delay = 250L << attempt;
            try {
                connection = (HttpURLConnection) new URL(url).openConnection();
                connection.setInstanceFollowRedirects(false);
                connection.setUseCaches(false);
                connection.setConnectTimeout(connectTimeout);
                connection.setReadTimeout(readTimeout);
                connection.setRequestProperty("Accept", "application/json");
                headers.forEach(connection::setRequestProperty);
                int status = connection.getResponseCode();
                if (status == 204) {
                    return null;
                }
                if (status == 200) {
                    return parse(connection);
                }
                if (attempt == retries || (status != 429 && status != 500 && status != 502
                        && status != 503 && status != 504)) {
                    throw REQUEST.error("HTTP " + status);
                }
                String retryAfter = connection.getHeaderField("Retry-After");
                if (retryAfter != null) {
                    if (!retryAfter.matches("[0-9]{1,2}") || Integer.parseInt(retryAfter) > 30) {
                        throw REQUEST.error("HTTP " + status + " requires a later retry");
                    }
                    delay = Math.max(delay, Long.parseLong(retryAfter) * 1000);
                }
            } catch (SocketTimeoutException e) {
                if (attempt == retries) {
                    throw REQUEST.error("HTTP request timed out");
                }
            } catch (IOException e) {
                // The exception message can contain query parameters or the response body.
                throw REQUEST.error("HTTP request failed (" + e.getClass().getSimpleName() + ")");
            } finally {
                if (connection != null) {
                    connection.disconnect();
                }
            }
            try {
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw REQUEST.error("HTTP retry interrupted");
            }
        }
    }

    static void checkInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw REQUEST.error("HTTP reader interrupted");
        }
    }

    private Object parse(HttpURLConnection connection) throws IOException {
        ByteArrayOutputStream content = new ByteArrayOutputStream();
        try (InputStream input = connection.getInputStream()) {
            byte[] buffer = new byte[8192];
            int count;
            while ((count = input.read(buffer)) != -1) {
                checkInterrupted();
                if (count > maxBytes - content.size()) {
                    throw RESPONSE.error("Page exceeds maxResponseBytes");
                }
                content.write(buffer, 0, count);
            }
        }
        try {
            Object page = JSON.parse(content.toByteArray());
            if (page == null) {
                throw RESPONSE.error("Expected a JSON page");
            }
            return page;
        } catch (JSONException e) {
            throw RESPONSE.error("Invalid JSON page");
        }
    }
}
