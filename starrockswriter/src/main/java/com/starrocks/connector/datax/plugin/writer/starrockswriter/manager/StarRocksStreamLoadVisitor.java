package com.starrocks.connector.datax.plugin.writer.starrockswriter.manager;

import java.io.Closeable;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.alibaba.fastjson2.JSON;
import com.starrocks.connector.datax.plugin.writer.starrockswriter.StarRocksWriterOptions;
import com.starrocks.connector.datax.plugin.writer.starrockswriter.row.StarRocksDelimiterParser;

import org.apache.commons.codec.binary.Base64;
import org.apache.http.HttpEntity;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.DefaultRedirectStrategy;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.impl.conn.PoolingHttpClientConnectionManager;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class StarRocksStreamLoadVisitor implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(StarRocksStreamLoadVisitor.class);

    private final StarRocksWriterOptions writerOptions;
    private final byte[] lineDelimiter;
    private final String basicAuthHeader;
    private final String columnsHeader;
    private final PoolingHttpClientConnectionManager connectionManager;
    private final CloseableHttpClient httpClient;
    private long pos;
    private static final String RESULT_FAILED = "Fail";
    private static final String RESULT_LABEL_EXISTED = "Label Already Exists";
    private static final String LAEBL_STATE_VISIBLE = "VISIBLE";
    private static final String LAEBL_STATE_COMMITTED = "COMMITTED";
    private static final String RESULT_LABEL_PREPARE = "PREPARE";
    private static final String RESULT_LABEL_ABORTED = "ABORTED";
    private static final String RESULT_LABEL_UNKNOWN = "UNKNOWN";

    public StarRocksStreamLoadVisitor(StarRocksWriterOptions writerOptions) {
        this.writerOptions = writerOptions;
        Map<String, Object> props = writerOptions.getLoadProps();
        String rawDelimiter = props == null ? null : (String) props.get("row_delimiter");
        this.lineDelimiter = StarRocksDelimiterParser.parse(rawDelimiter, "\n").getBytes(StandardCharsets.UTF_8);
        this.basicAuthHeader = getBasicAuthHeader(writerOptions.getUsername(), writerOptions.getPassword());
        List<String> cols = writerOptions.getColumns();
        if (cols != null && !cols.isEmpty() && StarRocksWriterOptions.StreamLoadFormat.CSV.equals(writerOptions.getStreamLoadFormat())) {
            this.columnsHeader = String.join(",", cols.stream().map(f -> String.format("`%s`", f)).collect(Collectors.toList()));
        } else {
            this.columnsHeader = null;
        }
        this.connectionManager = new PoolingHttpClientConnectionManager();
        this.connectionManager.setMaxTotal(4);
        this.connectionManager.setDefaultMaxPerRoute(4);
        this.httpClient = buildHttpClient(this.connectionManager);
    }

    public void doStreamLoad(StarRocksFlushTuple flushData) throws IOException {
        String host = getAvailableHost();
        if (null == host) {
            throw new IOException("None of the host in `load_url` could be connected.");
        }
        String loadUrl = new StringBuilder(host)
            .append("/api/")
            .append(writerOptions.getDatabase())
            .append("/")
            .append(writerOptions.getTable())
            .append("/_stream_load")
            .toString();
        if (LOG.isDebugEnabled()) {
            LOG.debug(String.format("Start to stream load batch: rows[%d] bytes[%d] label[%s].", flushData.getRows().size(), flushData.getBytes(), flushData.getLabel()));
        }
        StarRocksBatchEntity entity = new StarRocksBatchEntity(
                flushData.getRows(), writerOptions.getStreamLoadFormat(), lineDelimiter);
        Map<String, Object> loadResult = doHttpPut(loadUrl, flushData.getLabel(), entity);
        final String keyStatus = "Status";
        if (null == loadResult || !loadResult.containsKey(keyStatus)) {
            LOG.error("unknown result status. {}", loadResult);
            throw new IOException("Unable to flush data to StarRocks: unknown result status. " + loadResult);
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug(new StringBuilder("StreamLoad response:\n").append(JSON.toJSONString(loadResult)).toString());
        }
        if (RESULT_FAILED.equals(loadResult.get(keyStatus))) {
            StringBuilder errorBuilder = new StringBuilder("Failed to flush data to StarRocks.\n");
            String message = loadResult.containsKey("Message") ? String.valueOf(loadResult.get("Message")) : "";
            if (!message.isEmpty()) {
                errorBuilder.append(message);
                errorBuilder.append('\n');
            }
            if (loadResult.containsKey("ErrorURL")) {
                LOG.error("StreamLoad response: {}", loadResult);
                try {
                    errorBuilder.append(doHttpGet(loadResult.get("ErrorURL").toString()));
                    errorBuilder.append('\n');
                } catch (IOException e) {
                    LOG.warn("Get Error URL failed. {} ", loadResult.get("ErrorURL"), e);
                }
            } else {
                errorBuilder.append(JSON.toJSONString(loadResult));
                errorBuilder.append('\n');
            }
            Integer httpCode = loadResult.get("_httpCode") instanceof Integer ? (Integer) loadResult.get("_httpCode") : null;
            if (!isRetryableFailure(httpCode, message)) {
                throw new StarRocksStreamLoadFailedException(errorBuilder.toString(), loadResult, false, false);
            }
            throw new IOException(errorBuilder.toString());
        } else if (RESULT_LABEL_EXISTED.equals(loadResult.get(keyStatus))) {
            LOG.debug(new StringBuilder("StreamLoad response:\n").append(JSON.toJSONString(loadResult)).toString());
            // has to block-checking the state to get the final result
            checkLabelState(host, flushData.getLabel());
        }
    }

    static boolean isRetryableFailure(Integer httpCode, String message) {
        if (httpCode != null && (httpCode == 401 || httpCode == 403 || httpCode == 404 || httpCode == 413)) {
            return false;
        }
        if (message == null || message.isEmpty()) {
            return true;
        }
        String lower = message.toLowerCase(Locale.ROOT);
        if (lower.contains("exceed the max size")
                || lower.contains("strip_outer_array")
                || lower.contains("value is array type in json")
                || lower.contains("data_quality_error")
                || lower.contains("too many filtered rows")
                || lower.contains("access denied")
                || lower.contains("unknown database")
                || lower.contains("unknown table")
                || lower.contains("does not exist")) {
            return false;
        }
        return true;
    }

    private String getAvailableHost() {
        List<String> hostList = writerOptions.getLoadUrlList();
        if (hostList == null || hostList.isEmpty()) {
            return null;
        }
        long tmp = pos + hostList.size();
        for (; pos < tmp; pos++) {
            String rawHost = hostList.get((int) (pos % hostList.size()));
            String host = normalizeHostScheme(rawHost);
            if (tryHttpConnection(host)) {
                return host;
            }
        }
        return null;
    }

    private String normalizeHostScheme(String host) {
        if (host == null) {
            return null;
        }
        String trimmed = host.trim();
        if (trimmed.isEmpty()) {
            return trimmed;
        }
        if (hasScheme(trimmed)) {
            return trimmed;
        }
        return "http://" + trimmed;
    }

    private boolean hasScheme(String host) {
        return host.matches("^[a-zA-Z][a-zA-Z0-9+\\-.]*://.*");
    }

    private boolean tryHttpConnection(String host) {
        HttpURLConnection co = null;
        try {
            URL url = new URL(host);
            co = (HttpURLConnection) url.openConnection();
            co.setConnectTimeout(1000);
            // bounds the TLS handshake performed inside connect() for https
            co.setReadTimeout(1000);
            co.connect();
            return true;
        } catch (Exception e1) {
            LOG.warn("Failed to connect to address:{}", host, e1);
            return false;
        } finally {
            if (co != null) {
                co.disconnect();
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void checkLabelState(String host, String label) throws IOException {
        int idx = 0;
        while (true) {
            try {
                TimeUnit.SECONDS.sleep(Math.min(++idx, 5));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                break;
            }
            HttpGet httpGet = new HttpGet(new StringBuilder(host).append("/api/").append(writerOptions.getDatabase()).append("/get_load_state?label=").append(label).toString());
            httpGet.setHeader("Authorization", basicAuthHeader);
            httpGet.setHeader("Connection", "close");

            try (CloseableHttpResponse resp = httpClient.execute(httpGet)) {
                HttpEntity respEntity = getHttpEntity(resp);
                if (respEntity == null) {
                    throw new IOException(String.format("Failed to flush data to StarRocks, Error " +
                            "could not get the final state of label[%s].\n", label), null);
                }
                Map<String, Object> result = (Map<String, Object>) JSON.parse(EntityUtils.toString(respEntity));
                String labelState = (String) result.get("state");
                if (null == labelState) {
                    throw new IOException(String.format("Failed to flush data to StarRocks, Error " +
                            "could not get the final state of label[%s]. response[%s]\n", label, JSON.toJSONString(result)), null);
                }
                LOG.info(String.format("Checking label[%s] state[%s]\n", label, labelState));
                switch (labelState) {
                    case LAEBL_STATE_VISIBLE:
                    case LAEBL_STATE_COMMITTED:
                        return;
                    case RESULT_LABEL_PREPARE:
                        continue;
                    case RESULT_LABEL_ABORTED:
                        throw new StarRocksStreamLoadFailedException(String.format("Failed to flush data to StarRocks, Error " +
                                "label[%s] state[%s]\n", label, labelState), null, true);
                    case RESULT_LABEL_UNKNOWN:
                    default:
                        throw new IOException(String.format("Failed to flush data to StarRocks, Error " +
                                "label[%s] state[%s]\n", label, labelState), null);
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> doHttpPut(String loadUrl, String label, StarRocksBatchEntity entity) throws IOException {
        LOG.info(String.format("Executing stream load to: '%s', size: '%s'", loadUrl, entity.getContentLength()));
        HttpPut httpPut = new HttpPut(loadUrl);
        if (columnsHeader != null) {
            httpPut.setHeader("columns", columnsHeader);
        }
        if (null != writerOptions.getLoadProps()) {
            for (Map.Entry<String, Object> entry : writerOptions.getLoadProps().entrySet()) {
                httpPut.setHeader(entry.getKey(), String.valueOf(entry.getValue()));
            }
        }
        httpPut.setHeader("Expect", "100-continue");
        httpPut.setHeader("label", label);
        httpPut.setHeader("Content-Type", "application/x-www-form-urlencoded");
        httpPut.setHeader("Authorization", basicAuthHeader);
        httpPut.setEntity(entity);
        httpPut.setConfig(RequestConfig.custom().setRedirectsEnabled(true).build());
        try (CloseableHttpResponse resp = httpClient.execute(httpPut)) {
            int code = resp.getStatusLine().getStatusCode();
            HttpEntity respEntity = resp.getEntity();
            if (200 != code) {
                String errorText;
                try {
                    errorText = respEntity == null ? "" : EntityUtils.toString(respEntity);
                } catch (Exception err) {
                    errorText = "find errorText failed: " + err.getMessage();
                }
                LOG.warn("Request failed with code:{}, err:{}", code, errorText);
                Map<String, Object> errorMap = new HashMap<>();
                errorMap.put("Status", "Fail");
                errorMap.put("Message", errorText);
                errorMap.put("_httpCode", code);
                return errorMap;
            }
            if (null == respEntity) {
                LOG.warn("Request failed with empty response.");
                return null;
            }
            return (Map<String, Object>) JSON.parse(EntityUtils.toString(respEntity));
        }
    }

    private String getBasicAuthHeader(String username, String password) {
        String auth = username + ":" + password;
        byte[] encodedAuth = Base64.encodeBase64(auth.getBytes(StandardCharsets.UTF_8));
        return "Basic " + new String(encodedAuth, StandardCharsets.UTF_8);
    }

    private HttpEntity getHttpEntity(CloseableHttpResponse resp) {
        int code = resp.getStatusLine().getStatusCode();
        if (200 != code) {
            HttpEntity respEntity = resp.getEntity();
            String errorText;
            try {
                errorText = respEntity == null ? "" : EntityUtils.toString(respEntity);
            } catch (Exception err) {
                errorText = "find errorText failed: " + err.getMessage();
            }
            LOG.warn("Request failed with code:{}, err:{}", code, errorText);
            return null;
        }
        HttpEntity respEntity = resp.getEntity();
        if (null == respEntity) {
            LOG.warn("Request failed with empty response.");
            return null;
        }
        return respEntity;
    }

    private String doHttpGet(String getUrl) throws IOException {
        LOG.info("Executing GET from {}.", getUrl);
        HttpGet httpGet = new HttpGet(getUrl);
        try (CloseableHttpResponse resp = httpClient.execute(httpGet)) {
            HttpEntity respEntity = resp.getEntity();
            if (null == respEntity) {
                LOG.warn("Request failed with empty response.");
                return null;
            }
            return EntityUtils.toString(respEntity);
        }
    }

    private CloseableHttpClient buildHttpClient(PoolingHttpClientConnectionManager cm) {
        return HttpClients.custom()
            .setConnectionManager(cm)
            .setRedirectStrategy(new DefaultRedirectStrategy() {
                @Override
                protected boolean isRedirectable(String method) {
                    return true;
                }
            })
            .build();
    }

    @Override
    public void close() {
        try {
            httpClient.close();
        } catch (IOException e) {
            LOG.warn("Failed to close StarRocks HttpClient.", e);
        } finally {
            connectionManager.close();
        }
    }

}
