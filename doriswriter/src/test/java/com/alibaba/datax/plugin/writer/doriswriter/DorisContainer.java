package com.alibaba.datax.plugin.writer.doriswriter;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

/**
 * Doris 测试容器：一个 FE + 一个 BE 跑在同一容器里的 all-in-one 镜像。
 *
 * <p><b>镜像选择</b>：{@code apache/doris:all-in-one-<version>} 是 Doris 官方为下游 CI 提供的
 * 单容器测试夹具（见 apache/doris 仓库 {@code docker/runtime/all-in-one/4.1/README.md}），
 * 自带 HEALTHCHECK，FE 起来且 BE 注册存活后才会变成 healthy。镜像内 FE 配了
 * {@code force_olap_table_replication_num = 1}，建表不必写 replication_num。</p>
 *
 * <p><b>为什么 BE 的端口必须固定、而 FE 的可以随机</b>：all-in-one 镜像里 BE 把自己注册成
 * {@code 127.0.0.1}，Stream Load 时 FE 返回 307，{@code Location} 是
 * {@code http://127.0.0.1:<BE 的 webserver_port>}——也就是容器内的 BE。测试 JVM 会跟随这个
 * 重定向，因此<strong>宿主机上的那个端口必须等于 BE 上报的 webserver_port</strong>，只能用固定端口。
 * FE 不被任何重定向引用，用随机端口即可（{@link #mappedFeHttpPort()} 取回）。</p>
 *
 * <p><b>webserver_port 是怎么改的</b>：BE 的 http 端口由 BE 自己心跳上报给 FE，
 * {@code ALTER SYSTEM MODIFY BACKEND ... SET ("http_port"=...)} 是<b>不支持的</b>
 * （Doris 4.1 实测报 {@code unknown properties setting for key (http_port)}）。
 * 只能通过镜像支持的 {@code BE_CONFIG_EXTRA} 覆盖 {@code webserver_port}，
 * 并同步 {@code BE_HTTP_PORT}——镜像的 {@code health_check.sh} 用它探测 BE。</p>
 *
 * <p><b>为什么默认端口不是 8040</b>：CI 用 {@code mvn -T 1C} 并行构建模块，
 * dorisreader 与 doriswriter 会同时在跑。两者都要固定 BE 端口，若都用 8040，
 * 后启动的那个会拿到 {@code Bind for 0.0.0.0:8040 failed: port is already allocated}。
 * 因此按模块分配默认端口（reader 8040 / writer 8041），可用
 * {@code -Ddatax.doris.port.be.http.writer=...} 覆盖。</p>
 */
final class DorisContainer {

    /** Doris 4.1 系列：Stream Load 与 COPY INTO 两条导入链路都在。 */
    static final String IMAGE = "apache/doris:all-in-one-4.1.5";

    /** 容器内 FE 的固定端口，宿主机随机映射。 */
    static final int FE_HTTP_CONTAINER_PORT = 8030;
    static final int FE_QUERY_CONTAINER_PORT = 9030;

    /**
     * BE 的 webserver_port：容器内与宿主机<b>必须相同</b>，因为 FE 的 307 重定向按它拼地址。
     * 默认 8041 以避开 dorisreader 的 8040。
     */
    static final int BE_HTTP_PORT = Integer.getInteger("datax.doris.port.be.http.writer", 8041);

    static final String USERNAME = "root";
    static final String PASSWORD = "";

    private DorisContainer() {
    }

    static GenericContainer<?> newContainer() {
        GenericContainer<?> container =
                new GenericContainer<>(DockerImageName.parse(IMAGE))
                        .withExposedPorts(FE_HTTP_CONTAINER_PORT, FE_QUERY_CONTAINER_PORT, BE_HTTP_PORT)
                        // BE 是 C++ 进程，线程数远超默认 cgroup pids.max（Podman/CI 上常见 2048），
                        // 不够时 BE 直接 abort：Could not create thread (error 11) Resource temporarily unavailable
                        .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPidsLimit(65536L))
                        // webserver_port 只能由 BE 自己上报，改配置 + 让镜像的 health_check.sh
                        // 也去探这个端口，两者必须一起改
                        .withEnv("BE_CONFIG_EXTRA", "webserver_port = " + BE_HTTP_PORT)
                        .withEnv("BE_HTTP_PORT", String.valueOf(BE_HTTP_PORT))
                        // 用 entrypoint 的 ready 日志而不是镜像 HEALTHCHECK：
                        // Podman 4.3 不解析镜像里的 HEALTHCHECK，Wait.forHealthcheck() 在那边永远等不到
                        .waitingFor(Wait.forLogMessage(".*cluster is ready.*", 1)
                                .withStartupTimeout(Duration.ofMinutes(5)));
        // 用 setPortBindings 而不是 withCreateContainerCmdModifier 改 PortBindings：
        // Testcontainers 启动后会在 5s 内轮询 inspect 里的端口映射，只有它自己下发的
        // 绑定才会被记进端口等待表；手工改 HostConfig 的绑定在 Podman 上会让那一步超时。
        // "宿主:容器" —— FE 两个端口留空表示随机，BE 必须两端相同（307 的 Location 用容器内值）
        container.setPortBindings(Arrays.asList(
                ":" + FE_HTTP_CONTAINER_PORT,
                ":" + FE_QUERY_CONTAINER_PORT,
                BE_HTTP_PORT + ":" + BE_HTTP_PORT));
        return container;
    }

    /** 宿主机上 FE 的 MySQL 协议端口（随机映射）。 */
    static int mappedFeQueryPort(GenericContainer<?> container) {
        return container.getMappedPort(FE_QUERY_CONTAINER_PORT);
    }

    /** 宿主机上 FE 的 HTTP 端口（随机映射）。 */
    static int mappedFeHttpPort(GenericContainer<?> container) {
        return container.getMappedPort(FE_HTTP_CONTAINER_PORT);
    }

    /** 测试 JVM 连接 FE 的 MySQL 协议地址。 */
    static String jdbcUrl(GenericContainer<?> container, String database) {
        return "jdbc:mysql://127.0.0.1:" + mappedFeQueryPort(container) + "/" + database
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&serverTimezone=UTC&characterEncoding=utf8"
                // DataX 默认 socketTimeout 是 172800s，容器半死时用例会挂到 job 超时；
                // 显式收紧，让失败快速可见
                + "&socketTimeout=60000&connectTimeout=30000";
    }

    /** loadUrl 用 FE 的 HTTP 端口（Stream Load / copy upload 的入口）。 */
    static String loadUrl(GenericContainer<?> container) {
        return "127.0.0.1:" + mappedFeHttpPort(container);
    }

    static Connection openConnection(GenericContainer<?> container, String database) throws Exception {
        Class.forName("com.mysql.jdbc.Driver");
        Properties props = new Properties();
        props.setProperty("user", USERNAME);
        props.setProperty("password", PASSWORD);
        props.setProperty("useSSL", "false");
        props.setProperty("allowPublicKeyRetrieval", "true");
        return DriverManager.getConnection(jdbcUrl(container, database), props);
    }

    /**
     * 等 BE 真的可用：{@code Alive} 且已经上报磁盘容量。
     *
     * <p>必须有这一步：镜像的 ready 日志与 HEALTHCHECK 只保证「BE 注册且进程活着」，
     * 但建表还需要 BE 上报 storage_root_path。CI 上出现过 BE 已 alive、磁盘列表却是空的，
     * 于是 {@code CREATE TABLE} 直接失败：
     * {@code Failed to find enough backend ... hdd disks count={}}。</p>
     */
    static void awaitBackendReady(GenericContainer<?> container) throws Exception {
        long deadline = System.currentTimeMillis() + 180_000L;
        String last = "(未查询到 backends)";
        while (System.currentTimeMillis() < deadline) {
            try (Connection connection = openConnection(container, "");
                 Statement statement = connection.createStatement();
                 ResultSet rs = statement.executeQuery("SHOW BACKENDS")) {
                while (rs.next()) {
                    boolean alive = rs.getBoolean("Alive");
                    long total = readLong(rs, "TotalCapacity");
                    long avail = readLong(rs, "AvailCapacity");
                    last = "Alive=" + alive + " TotalCapacity=" + total + " AvailCapacity=" + avail;
                    if (alive && total > 0L && avail > 0L) {
                        return;
                    }
                }
            } catch (Exception e) {
                // FE 刚起来时 SHOW BACKENDS 偶发不可用，重试
                last = e.getClass().getSimpleName() + ": " + e.getMessage();
            }
            Thread.sleep(1000L);
        }
        throw new AssertionError("等待 BE 上报可用磁盘超时（180s），最后一次状态：" + last);
    }

    /**
     * {@code TotalCapacity} 在 Doris 里是字符串形式的容量（如 {@code "117.809 GB"}），
     * 只要非空非零即可判断磁盘已上报。
     */
    private static long readLong(ResultSet rs, String column) {
        try {
            String raw = rs.getString(column);
            if (raw == null || raw.trim().isEmpty()) {
                return 0L;
            }
            // "117.809 GB" / "0.000 " —— 只看数字部分是否为正
            StringBuilder numeric = new StringBuilder();
            for (char c : raw.trim().toCharArray()) {
                if ((c >= '0' && c <= '9') || c == '.') {
                    numeric.append(c);
                } else {
                    break;
                }
            }
            if (numeric.length() == 0) {
                return 0L;
            }
            return (long) (Double.parseDouble(numeric.toString()) * 1000);
        } catch (Exception e) {
            return 0L;
        }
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
    static void awaitCount(GenericContainer<?> container, String database, String table, int expected) {
        long deadline = System.currentTimeMillis() + 60_000L;
        int actual = -1;
        while (System.currentTimeMillis() < deadline) {
            try (Connection connection = openConnection(container, database)) {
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