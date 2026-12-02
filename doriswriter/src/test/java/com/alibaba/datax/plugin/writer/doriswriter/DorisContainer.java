package com.alibaba.datax.plugin.writer.doriswriter;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Ports;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.Properties;

/**
 * Doris 测试容器：一个 FE + 一个 BE 跑在同一容器里的 all-in-one 镜像。
 *
 * <p><b>镜像选择</b>：{@code apache/doris:all-in-one-<version>} 是 Doris 官方为下游 CI 提供的
 * 单容器测试夹具（见 apache/doris 仓库 {@code docker/runtime/all-in-one/4.1/README.md}），
 * 自带 HEALTHCHECK，FE 起来且 BE 注册存活后才会变成 healthy，因此测试里不需要 sleep。
 * 镜像内 FE 配了 {@code force_olap_table_replication_num = 1}，建表不必写 replication_num。</p>
 *
 * <p><b>为什么端口必须固定</b>：all-in-one 镜像里 BE 把自己注册成 {@code 127.0.0.1}，
 * Stream Load 时 FE 返回 307，重定向目标是 {@code 127.0.0.1:8040}——也就是容器内的 BE。
 * 测试 JVM 会用同一个 HTTP 客户端再发一次 PUT 到这个地址，因此宿主机上的 8040 必须
 * 指到容器的 8040。若映射成随机端口，重定向就落到宿主机上一个不存在的服务上，
 * 表现为 {@code Connect to 127.0.0.1:8040 failed: Connection refused}。
 * 三个端口都可用 {@code datax.doris.port.*} 系统属性覆盖，便于和本机已有 Doris 错开。</p>
 */
final class DorisContainer {

    /** Doris 4.1 系列：Stream Load 与 COPY INTO 两条导入链路都在。 */
    static final String IMAGE = "apache/doris:all-in-one-4.1.5";

    static final int FE_HTTP_PORT = Integer.getInteger("datax.doris.port.fe.http", 8030);
    static final int FE_QUERY_PORT = Integer.getInteger("datax.doris.port.fe.query", 9030);
    static final int BE_HTTP_PORT = Integer.getInteger("datax.doris.port.be.http", 8040);

    static final String USERNAME = "root";
    static final String PASSWORD = "";

    private DorisContainer() {
    }

    static GenericContainer<?> newContainer() {
        return new GenericContainer<>(DockerImageName.parse(IMAGE))
                .withExposedPorts(FE_HTTP_PORT, FE_QUERY_PORT, BE_HTTP_PORT)
                // 容器端口 == 宿主端口：BE 注册的 127.0.0.1:8040 重定向必须能被测试 JVM 接住
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                        bind(FE_HTTP_PORT), bind(FE_QUERY_PORT), bind(BE_HTTP_PORT)))
                .waitingFor(Wait.forHealthcheck().withStartupTimeout(Duration.ofMinutes(5)));
    }

    private static com.github.dockerjava.api.model.PortBinding bind(int port) {
        return new com.github.dockerjava.api.model.PortBinding(
                Ports.Binding.bindPort(port), new ExposedPort(port));
    }

    /** 测试 JVM 连接 FE 的 MySQL 协议地址。 */
    static String jdbcUrl(String database) {
        return "jdbc:mysql://127.0.0.1:" + FE_QUERY_PORT + "/" + database
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&serverTimezone=UTC&characterEncoding=utf8"
                // DataX 默认 socketTimeout 是 172800s，容器半死时用例会挂到 job 超时；
                // 显式收紧，让失败快速可见
                + "&socketTimeout=60000&connectTimeout=30000";
    }

    /** loadUrl 用 FE 的 HTTP 端口（Stream Load / copy upload 的入口）。 */
    static String loadUrl() {
        return "127.0.0.1:" + FE_HTTP_PORT;
    }

    static Connection openConnection(String database) throws Exception {
        Class.forName("com.mysql.jdbc.Driver");
        Properties props = new Properties();
        props.setProperty("user", USERNAME);
        props.setProperty("password", PASSWORD);
        props.setProperty("useSSL", "false");
        props.setProperty("allowPublicKeyRetrieval", "true");
        return DriverManager.getConnection(jdbcUrl(database), props);
    }

    static String queryString(Connection connection, String sql) throws Exception {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    static int queryInt(Connection connection, String sql) throws Exception {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            return rs.next() ? rs.getInt(1) : -1;
        }
    }

    static void execute(Connection connection, String sql) throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    /**
     * 轮询等待期望行数：Doris 导入在事务 publish 之后才可见，
     * close() 刚返回时立刻 select 可能读到 0 行，直接断言会偶发失败。
     */
    static void awaitCount(String database, String table, int expected) {
        long deadline = System.currentTimeMillis() + 60_000L;
        int actual = -1;
        while (System.currentTimeMillis() < deadline) {
            try (Connection connection = openConnection(database)) {
                actual = queryInt(connection, "SELECT COUNT(*) FROM " + table);
            } catch (Exception e) {
                // 表刚建好时偶有元数据延迟，忽略后重试
            }
            if (actual == expected) {
                return;
            }
            try {
                Thread.sleep(500L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        throw new AssertionError("等待 " + database + "." + table + " 行数变为 " + expected + " 超时，实际 " + actual);
    }
}