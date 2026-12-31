package com.alibaba.datax.plugin.reader.elasticsearchreader;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONException;
import com.alibaba.fastjson2.JSONObject;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static com.alibaba.datax.plugin.reader.elasticsearchreader.ElasticsearchReaderErrorCode.CONFIG;
import static com.alibaba.datax.plugin.reader.elasticsearchreader.ElasticsearchReaderErrorCode.REQUEST;
import static com.alibaba.datax.plugin.reader.elasticsearchreader.ElasticsearchReaderErrorCode.RESPONSE;

/** Each request belongs to a single scroll. Retrying a lost response can skip a page. */
final class ScrollClient {
    private final String endpoint;
    private final String authorization;
    private final int connectTimeout;
    private final int readTimeout;
    private final int maxBytes;

    ScrollClient(Configuration config) {
        endpoint = endpoint(config.getString("endpoint", ""));
        connectTimeout = positive(config, "connectTimeoutMs", 10000);
        readTimeout = positive(config, "readTimeoutMs", 60000);
        maxBytes = positive(config, "maxResponseBytes", 64 * 1024 * 1024);
        String username = config.getString("username");
        String password = config.getString("password");
        if (username == null && password == null) {
            authorization = null;
        } else if (username == null || username.isEmpty() || username.contains(":") || password == null) {
            throw CONFIG.error("Specify both username and password for Basic authentication");
        } else {
            byte[] credentials = (username + ":" + password).getBytes(StandardCharsets.UTF_8);
            authorization = "Basic " + Base64.getEncoder().encodeToString(credentials);
        }
    }

    static int positive(Configuration config, String name, int fallback) {
        int value = config.getInt(name, fallback);
        if (value <= 0) {
            throw CONFIG.error(name + " must be positive");
        }
        return value;
    }

    private static String endpoint(String address) {
        try {
            URI uri = new URI(address);
            if (uri.getHost() == null || uri.getUserInfo() != null || uri.getFragment() != null
                    || uri.getQuery() != null || !("http".equalsIgnoreCase(uri.getScheme())
                    || "https".equalsIgnoreCase(uri.getScheme()))) {
                throw CONFIG.error("Expected an HTTP(S) endpoint without credentials, query or fragment");
            }
            return address.endsWith("/") ? address.substring(0, address.length() - 1) : address;
        } catch (URISyntaxException e) {
            throw CONFIG.error("Invalid endpoint");
        }
    }

    JSONObject request(String method, String path, JSONObject body) {
        HttpURLConnection connection = null;
        try {
            connection = (HttpURLConnection) new URL(endpoint + path).openConnection();
            connection.setInstanceFollowRedirects(false);
            connection.setConnectTimeout(connectTimeout);
            connection.setReadTimeout(readTimeout);
            connection.setRequestMethod(method);
            connection.setDoOutput(true);
            connection.setRequestProperty("Content-Type", "application/json");
            if (authorization != null) {
                connection.setRequestProperty("Authorization", authorization);
            }
            byte[] data = JSON.toJSONBytes(body);
            connection.setFixedLengthStreamingMode(data.length);
            try (OutputStream out = connection.getOutputStream()) {
                out.write(data);
            }
            int status = connection.getResponseCode();
            if (status != 200) {
                throw REQUEST.error(method + " " + path + " returned HTTP " + status);
            }
            try (InputStream input = connection.getInputStream()) {
                return parse(input);
            }
        } catch (IOException e) {
            throw REQUEST.error(method + " " + path + " failed (" + e.getClass().getSimpleName() + ")");
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }

    private JSONObject parse(InputStream input) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        int count;
        while ((count = input.read(buffer)) != -1) {
            if (count > maxBytes - bytes.size()) {
                throw RESPONSE.error("Elasticsearch response exceeds maxResponseBytes");
            }
            bytes.write(buffer, 0, count);
        }
        try {
            JSONObject result = JSON.parseObject(bytes.toByteArray());
            if (result == null) {
                throw RESPONSE.error("Expected an Elasticsearch response");
            }
            return result;
        } catch (JSONException e) {
            throw RESPONSE.error("Invalid Elasticsearch response");
        }
    }
}
