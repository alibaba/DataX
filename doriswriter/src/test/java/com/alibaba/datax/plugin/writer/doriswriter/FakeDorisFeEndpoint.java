package com.alibaba.datax.plugin.writer.doriswriter;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

/**
 * 本地假 FE 端点：只服务 {@link DorisUtil#getLoadHost} 的连通性探测与
 * {@link DorisUtil#checkIsStreamLoad} 的 {@code PUT /copy/upload} 探测。
 *
 * <p>不用 mockStatic(DorisUtil) 的原因：Mockito 的静态 mock 只对创建它的线程生效，
 * 而 {@code DorisWriterManager.asyncFlush} 跑在独立 flush 线程上，探测会落回真实实现。
 * 这里用 JDK 自带 HttpServer 起一个真实的 loopback 端点，让探测代码原样执行：</p>
 * <ul>
 *   <li>非 cloud：{@code /copy/upload} 返回 200 + {@code code != 0} → 判定 Stream Load；</li>
 *   <li>cloud：返回 307 + Location → 判定 COPY INTO。</li>
 * </ul>
 */
final class FakeDorisFeEndpoint implements AutoCloseable {

    private final HttpServer server;

    private FakeDorisFeEndpoint(HttpServer server) {
        this.server = server;
    }

    static FakeDorisFeEndpoint start(boolean cloudMode) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        // getLoadHost 的 checkConnection 只要求 TCP/HTTP 可达
        server.createContext("/", exchange -> {
            byte[] body = "ok".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.createContext("/copy/upload", exchange -> {
            if (cloudMode) {
                exchange.getResponseHeaders().add("Location",
                        "http://127.0.0.1:" + server.getAddress().getPort() + "/fake-object-storage");
                exchange.sendResponseHeaders(307, -1);
                exchange.close();
            } else {
                // 非 cloud FE 的真实应答形态：HTTP 200，body 里 code != 0
                byte[] body = ("{\"msg\":\"success\",\"code\":1,"
                        + "\"data\":{\"code\":\"1\",\"exception\":\"copy not supported\"}}")
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(body);
                }
            }
        });
        server.start();
        return new FakeDorisFeEndpoint(server);
    }

    /** Keys.loadUrl 需要的 host:port 形式。 */
    String loadUrl() {
        return "127.0.0.1:" + server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(0);
    }
}