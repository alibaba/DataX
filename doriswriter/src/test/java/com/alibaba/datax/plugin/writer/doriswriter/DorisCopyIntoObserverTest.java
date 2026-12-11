package com.alibaba.datax.plugin.writer.doriswriter;

import com.alibaba.datax.common.util.Configuration;
import org.apache.http.HttpEntity;
import org.apache.http.StatusLine;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.http.impl.client.HttpClients;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

/**
 * issue #1690：{@link DorisCopyIntoObserver} 的失败路径改抛 {@link DorisWriterException}。
 * 用 Mockito 伪造 HTTP 层，验证异常类型、message 与 needReCreateLabel 语义不变。
 */
class DorisCopyIntoObserverTest {

    private static Keys options() {
        return new Keys(Configuration.from("{"
                + "\"username\":\"root\",\"password\":\"\","
                + "\"column\":[\"id\",\"name\"],"
                + "\"loadUrl\":[\"127.0.0.1:8030\"],"
                + "\"loadProps\":{\"format\":\"csv\"},"
                + "\"connection\":[{"
                + "\"jdbcUrl\":\"jdbc:mysql://127.0.0.1:9030/copy_test\","
                + "\"selectedDatabase\":\"copy_test\","
                + "\"table\":[\"t\"]}]"
                + "}"));
    }

    private static CloseableHttpResponse response(int statusCode, String body) throws Exception {
        CloseableHttpResponse response = mock(CloseableHttpResponse.class, RETURNS_DEEP_STUBS);
        StatusLine statusLine = response.getStatusLine();
        when(statusLine.getStatusCode()).thenReturn(statusCode);
        when(statusLine.getReasonPhrase()).thenReturn("TEST");
        HttpEntity entity = body == null ? null : new StringEntity(body, StandardCharsets.UTF_8);
        when(response.getEntity()).thenReturn(entity);
        return response;
    }

    @Test
    @DisplayName("upload 非 200：抛 DorisWriterException，needReCreateLabel=true")
    void uploadFailureThrowsCanonicalException() throws Exception {
        HttpClientBuilder builder = mock(HttpClientBuilder.class);
        CloseableHttpClient client = mock(CloseableHttpClient.class);
        when(builder.disableRedirectHandling()).thenReturn(builder);
        when(builder.build()).thenReturn(client);
        CloseableHttpResponse uploadResponse = response(500, "boom");
        when(client.execute(any(HttpUriRequest.class))).thenReturn(uploadResponse);

        try (MockedStatic<HttpClients> httpClients = mockStatic(HttpClients.class)) {
            httpClients.when(HttpClients::custom).thenReturn(builder);
            DorisCopyIntoObserver observer = new DorisCopyIntoObserver(options());

            DorisWriterException e = assertThrows(DorisWriterException.class,
                    () -> observer.put("http://127.0.0.1:8030/copy/upload", "file-1",
                            "1\talice".getBytes(StandardCharsets.UTF_8)));
            assertTrue(e.needReCreateLabel());
            assertEquals("upload file error: file-1", e.getMessage());
        }
    }

    @Test
    @DisplayName("commit 非 200：抛 DorisWriterException，needReCreateLabel=true")
    void commitHttpFailureThrowsCanonicalException() throws Exception {
        HttpClientBuilder builder = mock(HttpClientBuilder.class);
        CloseableHttpClient client = mock(CloseableHttpClient.class);
        when(builder.disableRedirectHandling()).thenReturn(builder);
        when(builder.build()).thenReturn(client);
        CloseableHttpResponse commitResponse = response(500, null);
        when(client.execute(any(HttpUriRequest.class))).thenReturn(commitResponse);

        try (MockedStatic<HttpClients> httpClients = mockStatic(HttpClients.class)) {
            httpClients.when(HttpClients::custom).thenReturn(builder);
            DorisCopyIntoObserver observer = new DorisCopyIntoObserver(options());

            DorisWriterException e = assertThrows(DorisWriterException.class,
                    () -> observer.executeCopy("http://127.0.0.1:8030", "file-1"));
            assertTrue(e.needReCreateLabel());
            assertEquals("commit error with file: file-1", e.getMessage());
        }
    }

    @Test
    @DisplayName("commit 返回业务失败：抛 DorisWriterException，message 带响应与 SQL")
    void commitBusinessFailureThrowsCanonicalException() throws Exception {
        HttpClientBuilder builder = mock(HttpClientBuilder.class);
        CloseableHttpClient client = mock(CloseableHttpClient.class);
        when(builder.disableRedirectHandling()).thenReturn(builder);
        when(builder.build()).thenReturn(client);
        // code != 0 → handleCommitResponse=false
        String body = "{\"code\":1,\"msg\":\"copy failed\",\"data\":{}}";
        CloseableHttpResponse commitResponse = response(200, body);
        when(client.execute(any(HttpUriRequest.class))).thenReturn(commitResponse);

        try (MockedStatic<HttpClients> httpClients = mockStatic(HttpClients.class)) {
            httpClients.when(HttpClients::custom).thenReturn(builder);
            DorisCopyIntoObserver observer = new DorisCopyIntoObserver(options());

            DorisWriterException e = assertThrows(DorisWriterException.class,
                    () -> observer.executeCopy("http://127.0.0.1:8030", "file-1"));
            assertTrue(e.needReCreateLabel());
            assertTrue(e.getMessage().contains("commit error"), e.getMessage());
            assertTrue(e.getMessage().contains("copy failed"), e.getMessage());
            assertTrue(e.getMessage().contains("COPY INTO copy_test.t"), e.getMessage());
        }
    }

    @Test
    @DisplayName("commit 成功：不抛异常（成功路径不受改名影响）")
    void commitSuccessDoesNotThrow() throws Exception {
        HttpClientBuilder builder = mock(HttpClientBuilder.class);
        CloseableHttpClient client = mock(CloseableHttpClient.class);
        when(builder.disableRedirectHandling()).thenReturn(builder);
        when(builder.build()).thenReturn(client);
        String body = "{\"code\":0,\"msg\":\"success\",\"data\":{\"code\":\"0\","
                + "\"result\":{\"state\":\"FINISHED\",\"msg\":\"\"}}}";
        CloseableHttpResponse commitResponse = response(200, body);
        when(client.execute(any(HttpUriRequest.class))).thenReturn(commitResponse);

        try (MockedStatic<HttpClients> httpClients = mockStatic(HttpClients.class)) {
            httpClients.when(HttpClients::custom).thenReturn(builder);
            DorisCopyIntoObserver observer = new DorisCopyIntoObserver(options());
            observer.executeCopy("http://127.0.0.1:8030", "file-1");
        }
    }

    @Test
    @DisplayName("旧类 catch 仍能捕获别名实例：兼容路径的 instanceof 语义")
    @SuppressWarnings("deprecation")
    void legacyAliasIsInstanceOfCanonicalType() {
        DorisWriterExcetion legacy = new DorisWriterExcetion("legacy failure", true);
        assertTrue(legacy instanceof DorisWriterException);
        assertFalse(new DorisWriterException("canonical failure", true) instanceof DorisWriterExcetion,
                "新类实例不是旧类实例：插件内部已不再抛旧类，精确 catch 旧类的下游需迁移");
    }
}