package com.alibaba.datax.plugin.writer.doriswriter;

import com.alibaba.datax.common.util.Configuration;
import org.apache.http.HttpEntity;
import org.apache.http.StatusLine;
import org.apache.http.client.RedirectStrategy;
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
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

/**
 * issue #1690：{@link DorisStreamLoadObserver} 在 label 状态 ABORTED 时
 * 改抛 {@link DorisWriterException}（needReCreateLabel=true），触发换 label 重试。
 * HTTP 层用 Mockito 伪造，不发起真实请求。
 */
class DorisStreamLoadObserverTest {

    private static Keys options(String loadUrl) {
        return new Keys(Configuration.from("{"
                + "\"username\":\"root\",\"password\":\"\","
                + "\"column\":[\"id\",\"name\"],"
                + "\"loadUrl\":[\"" + loadUrl + "\"],"
                + "\"loadProps\":{\"format\":\"csv\"},"
                + "\"connection\":[{"
                + "\"jdbcUrl\":\"jdbc:mysql://127.0.0.1:9030/stream_test\","
                + "\"selectedDatabase\":\"stream_test\","
                + "\"table\":[\"t\"]}]"
                + "}"));
    }

    private static CloseableHttpResponse response(int statusCode, String body) throws Exception {
        CloseableHttpResponse response = mock(CloseableHttpResponse.class, RETURNS_DEEP_STUBS);
        StatusLine statusLine = response.getStatusLine();
        when(statusLine.getStatusCode()).thenReturn(statusCode);
        HttpEntity entity = body == null ? null : new StringEntity(body, StandardCharsets.UTF_8);
        when(response.getEntity()).thenReturn(entity);
        return response;
    }

    private static WriterTuple tuple() {
        return new WriterTuple("label-0", 7L,
                Collections.singletonList("1\talice".getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    @DisplayName("label 状态 ABORTED：抛 DorisWriterException，needReCreateLabel=true")
    void abortedLabelThrowsCanonicalException() throws Exception {
        HttpClientBuilder builder = mock(HttpClientBuilder.class, RETURNS_DEEP_STUBS);
        CloseableHttpClient client = mock(CloseableHttpClient.class);
        when(builder.setRedirectStrategy(any(RedirectStrategy.class))).thenReturn(builder);
        when(builder.build()).thenReturn(client);
        // 第一次 PUT：Label Already Exists → 进入 get_load_state 轮询
        // 随后 GET：data=ABORTED → 抛可重试异常
        CloseableHttpResponse putResponse = response(200, "{\"Status\":\"Label Already Exists\"}");
        CloseableHttpResponse getResponse = response(200, "{\"data\":\"ABORTED\"}");
        when(client.execute(any(HttpUriRequest.class))).thenReturn(putResponse, getResponse);

        try (FakeDorisFeEndpoint fe = FakeDorisFeEndpoint.start(false);
             MockedStatic<HttpClients> httpClients = mockStatic(HttpClients.class)) {
            httpClients.when(HttpClients::custom).thenReturn(builder);
            httpClients.when(HttpClients::createDefault).thenReturn(client);
            DorisStreamLoadObserver observer = new DorisStreamLoadObserver(options(fe.loadUrl()));

            DorisWriterException e = assertThrows(DorisWriterException.class,
                    () -> observer.streamLoad(tuple()));
            assertTrue(e.needReCreateLabel(), "ABORTED 必须触发换 label 重试");
            assertTrue(e.getMessage().contains("label[label-0]"), e.getMessage());
            assertTrue(e.getMessage().contains("state[ABORTED]"), e.getMessage());
        }
    }

    @Test
    @DisplayName("label 状态 VISIBLE：视为成功，不抛异常")
    void visibleLabelIsSuccess() throws Exception {
        HttpClientBuilder builder = mock(HttpClientBuilder.class, RETURNS_DEEP_STUBS);
        CloseableHttpClient client = mock(CloseableHttpClient.class);
        when(builder.setRedirectStrategy(any(RedirectStrategy.class))).thenReturn(builder);
        when(builder.build()).thenReturn(client);
        CloseableHttpResponse putResponse = response(200, "{\"Status\":\"Label Already Exists\"}");
        CloseableHttpResponse getResponse = response(200, "{\"data\":\"VISIBLE\"}");
        when(client.execute(any(HttpUriRequest.class))).thenReturn(putResponse, getResponse);

        try (FakeDorisFeEndpoint fe = FakeDorisFeEndpoint.start(false);
             MockedStatic<HttpClients> httpClients = mockStatic(HttpClients.class)) {
            httpClients.when(HttpClients::custom).thenReturn(builder);
            httpClients.when(HttpClients::createDefault).thenReturn(client);
            DorisStreamLoadObserver observer = new DorisStreamLoadObserver(options(fe.loadUrl()));
            observer.streamLoad(tuple());
        }
    }

    @Test
    @DisplayName("Status=Fail：仍是普通 IOException（不带换 label 语义，行为不变）")
    void failedStatusThrowsPlainIoException() throws Exception {
        HttpClientBuilder builder = mock(HttpClientBuilder.class, RETURNS_DEEP_STUBS);
        CloseableHttpClient client = mock(CloseableHttpClient.class);
        when(builder.setRedirectStrategy(any(RedirectStrategy.class))).thenReturn(builder);
        when(builder.build()).thenReturn(client);
        CloseableHttpResponse putResponse = response(200, "{\"Status\":\"Fail\",\"Message\":\"bad data\"}");
        when(client.execute(any(HttpUriRequest.class))).thenReturn(putResponse);

        try (FakeDorisFeEndpoint fe = FakeDorisFeEndpoint.start(false);
             MockedStatic<HttpClients> httpClients = mockStatic(HttpClients.class)) {
            httpClients.when(HttpClients::custom).thenReturn(builder);
            DorisStreamLoadObserver observer = new DorisStreamLoadObserver(options(fe.loadUrl()));

            java.io.IOException e = assertThrows(java.io.IOException.class,
                    () -> observer.streamLoad(tuple()));
            assertTrue(!(e instanceof DorisWriterException),
                    "Fail 状态不应被包装成可换 label 的异常");
            assertTrue(e.getMessage().contains("Failed to flush data to Doris"), e.getMessage());
        }
    }

    @Test
    @DisplayName("urlDecode 行为不受改名影响")
    void urlDecodeUnchanged() {
        DorisStreamLoadObserver observer = new DorisStreamLoadObserver(options("127.0.0.1:8030"));
        // 字面 '+' 被保护成 %2B，解码后仍是 '+'（不是空格）
        assertEquals("a+b", observer.urlDecode("a+b"));
        assertEquals("a%b", observer.urlDecode("a%b"));
        assertEquals("中文", observer.urlDecode("%E4%B8%AD%E6%96%87"));
    }
}