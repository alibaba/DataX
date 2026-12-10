package com.alibaba.datax.testsupport.containers;

import com.alibaba.datax.common.testsupport.Await;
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
import java.util.concurrent.Callable;

/**
 * Doris 测试容器：一个 FE + 一个 BE 跑在同一容器里的 all-in-one 镜像，
 * 含 Podman 兼容处理（pidsLimit / 日志等待 / setPortBindings）。
 *
 * <p><b>镜像选择</b>：{@code apache/doris:all-in-one-<version>} 是 Doris 官方为下游 CI 提供的
 * 单容器测试夹具（见 apache/doris 仓库 {@code docker/runtime/all-in-one/4.1/README.md}），
 * 自带 HEALTHCHECK，FE 起来且 BE 注册存活后才会变成 healthy。镜像内 FE 配了
 * {@code force_olap_table_replication_num = 1}，建表不必写 replication_num。</p>
 *
 * <p><b>为什么 BE 的端口有时必须固定、而 FE 的可以随机</b>：all-in-one 镜像里 BE 把自己注册成
 * {@code 127.0.0.1}，Stream Load 时 FE 返回 307，{@code Location} 是
 * {@code http://127.0.0.1:<BE 的 webserver_port>}——也就是容器内的 BE。测试 JVM 会跟随这个
 * 重定向，因此<strong>宿主机上的那个端口必须等于 BE 上报的 webserver_port</strong>，只能用固定端口。
 * FE 不被任何重定向引用，用随机端口即可。只走 JDBC 的 Reader 不触碰 307，
 * 用 {@link #newContainer()} 全随机映射即可。</p>
 *
 * <p><b>webserver_port 是怎么改的</b>：BE 的 http 端口由 BE 自己心跳上报给 FE，
 * {@code ALTER SYSTEM MODIFY BACKEND ... SET ("http_port"=...)} 是<b>不支持的</b>
 * （Doris 4.1 实测报 {@code unknown properties setting for key (http_port)}）。
 * 只能通过镜像支持的 {@code BE_CONFIG_EXTRA} 覆盖 {@code webserver_port}，
 * 并同步 {@code BE_HTTP_PORT}——镜像的 {@code health_check.sh} 用它探测 BE。</p>
 *
 * <p><b>为什么固定端口默认不是 8040</b>：CI 用 {@code mvn -T 1C} 并行构建模块，
 * dorisreader 与 doriswriter 可能同时在跑。若都固定同一端口，
 * 后启动的那个会拿到 {@code Bind for 0.0.0.0:8040 failed: port is already allocated}。
 * 因此 writer 默认 8041，可用 {@code -Ddatax.doris.port.be.http.writer=...} 覆盖。</p>
 */
public final class DorisContainer {

    /** Doris 4.1 系列：Stream Load 与 COPY INTO 两条导入链路都在。 */
    public static final String IMAGE = "apache/doris:all-in-one-4.1.5";

    /** 容器内 FE 的固定端口，宿主机随机映射。 */
    public static final int FE_HTTP_CONTAINER_PORT = 8030;
    public static final int FE_QUERY_CONTAINER_PORT = 9030;

    /** 全随机映射模式下 BE 的容器内端口（Reader 只走 JDBC，不触碰 307）。 */
    public static final int BE_HTTP_CONTAINER_PORT = 8040;

    /**
     * Stream Load 模式下 BE 的 webserver_port：容器内与宿主机<b>必须相同</b>，
     * 因为 FE 的 307 重定向按它拼地址。默认 8041 以避开全随机模式的 8040。
     */
    public static final int BE_HTTP_PORT = Integer.getInteger("datax.doris.port.be.http.writer", 8041);

    public static final String USERNAME = "root";
    public static final String PASSWORD = "";

    private DorisContainer() {
    }

    /**
     * 全随机映射（只走 JDBC 的场景，如 dorisreader）：不会与其它模块抢宿主端口。
     */
    public static GenericContainer<?> newContainer() {
        GenericContainer<?> container = baseContainer(BE_HTTP_CONTAINER_PORT);
        // 全部随机映射；用 setPortBindings 让 Testcontainers 自己下发绑定，
        // 它启动后要轮询 inspect 里的端口映射，手工改 HostConfig 在 Podman 上会超时
        container.setPortBindings(Arrays.asList(
                ":" + FE_HTTP_CONTAINER_PORT,
                ":" + FE_QUERY_CONTAINER_PORT,
                ":" + BE_HTTP_CONTAINER_PORT));
        return container;
    }

    /**
     * Stream Load 模式（如 doriswriter）：FE 随机映射，BE 固定 {@link #BE_HTTP_PORT} 两端一致。
     */
    public static GenericContainer<?> newStreamLoadContainer() {
        GenericContainer<?> container = baseContainer(BE_HTTP_PORT)
                // webserver_port 只能由 BE 自己上报，改配置 + 让镜像的 health_check.sh
                // 也去探这个端口，两者必须一起改
                .withEnv("BE_CONFIG_EXTRA", "webserver_port = " + BE_HTTP_PORT)
                .withEnv("BE_HTTP_PORT", String.valueOf(BE_HTTP_PORT));
        // "宿主:容器" —— FE 两个端口留空表示随机，BE 必须两端相同（307 的 Location 用容器内值）
        container.setPortBindings(Arrays.asList(
                ":" + FE_HTTP_CONTAINER_PORT,
                ":" + FE_QUERY_CONTAINER_PORT,
                BE_HTTP_PORT + ":" + BE_HTTP_PORT));
        return container;
    }

    private static GenericContainer<?> baseContainer(int beHttpPort) {
        return new GenericContainer<>(DockerImageName.parse(IMAGE))
                .withExposedPorts(FE_HTTP_CONTAINER_PORT, FE_QUERY_CONTAINER_PORT, beHttpPort)
                // BE 是 C++ 进程，线程数远超默认 cgroup pids.max（Podman/CI 上常见 2048），
                // 不够时 BE 直接 abort：Could not create thread (error 11) Resource temporarily unavailable
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPidsLimit(65536L))
                // 用 entrypoint 的 ready 日志而不是镜像 HEALTHCHECK：
                // Podman 4.3 不解析镜像里的 HEALTHCHECK，Wait.forHealthcheck() 在那边永远等不到
                .waitingFor(Wait.forLogMessage(".*cluster is ready.*", 1)
                        .withStartupTimeout(Duration.ofMinutes(5)));
    }

    /** 宿主机上 FE 的 MySQL 协议端口（随机映射）。 */
    public static int mappedFeQueryPort(GenericContainer<?> container) {
        return container.getMappedPort(FE_QUERY_CONTAINER_PORT);
    }

    /** 宿主机上 FE 的 HTTP 端口（随机映射）。 */
    public static int mappedFeHttpPort(GenericContainer<?> container) {
        return container.getMappedPort(FE_HTTP_CONTAINER_PORT);
    }

    /** 测试 JVM 连接 FE 的 MySQL 协议地址。 */
    public static String jdbcUrl(GenericContainer<?> container, String database) {
        return "jdbc:mysql://127.0.0.1:" + mappedFeQueryPort(container) + "/" + database
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&serverTimezone=UTC&characterEncoding=utf8"
                // DataX 默认 socketTimeout 是 172800s，容器半死时用例会挂到 job 超时；
                // 显式收紧，让失败快速可见
                + "&socketTimeout=60000&connectTimeout=30000";
    }

    /** loadUrl 用 FE 的 HTTP 端口（Stream Load / copy upload 的入口）。 */
    public static String loadUrl(GenericContainer<?> container) {
        return "127.0.0.1:" + mappedFeHttpPort(container);
    }

    public static Connection openConnection(GenericContainer<?> container, String database) throws Exception {
        return openConnection(container, database, USERNAME, PASSWORD);
    }

    /** 指定账号连接（Reader 用例建带密码的测试用户后用它验证权限路径）。 */
    public static Connection openConnection(GenericContainer<?> container, String database,
                                            String username, String password) throws Exception {
        Class.forName("com.mysql.jdbc.Driver");
        Properties props = new Properties();
        props.setProperty("user", username);
        props.setProperty("password", password);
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
    public static void awaitBackendReady(final GenericContainer<?> container) {
        Await.until("Doris BE 上报可用磁盘", 180_000L, 1000L, new Callable<Boolean>() {
            @Override
            public Boolean call() throws Exception {
                try (Connection connection = openConnection(container, "");
                     Statement statement = connection.createStatement();
                     ResultSet rs = statement.executeQuery("SHOW BACKENDS")) {
                    while (rs.next()) {
                        boolean alive = rs.getBoolean("Alive");
                        long total = readCapacity(rs, "TotalCapacity");
                        long avail = readCapacity(rs, "AvailCapacity");
                        if (alive && total > 0L && avail > 0L) {
                            return true;
                        }
                    }
                }
                return false;
            }
        }, new java.util.function.Supplier<String>() {
            @Override
            public String get() {
                try (Connection connection = openConnection(container, "");
                     Statement statement = connection.createStatement();
                     ResultSet rs = statement.executeQuery("SHOW BACKENDS")) {
                    StringBuilder sb = new StringBuilder();
                    while (rs.next()) {
                        sb.append("Alive=").append(rs.getBoolean("Alive"))
                                .append(" TotalCapacity=").append(rs.getString("TotalCapacity"))
                                .append(" AvailCapacity=").append(rs.getString("AvailCapacity"))
                                .append("; ");
                    }
                    return sb.length() == 0 ? "(未查询到 backends)" : sb.toString();
                } catch (Exception e) {
                    return "SHOW BACKENDS 失败: " + e;
                }
            }
        });
    }

    /**
     * {@code TotalCapacity} 在 Doris 里是字符串形式的容量（如 {@code "117.809 GB"}），
     * 只要非空非零即可判断磁盘已上报。
     */
    private static long readCapacity(ResultSet rs, String column) {
        try {
            return parseCapacity(rs.getString(column));
        } catch (Exception e) {
            return 0L;
        }
    }

    /**
     * 解析容量字符串（包级可见便于免 Docker 单测）：只取前缀数字部分，
     * 空/非法/零都返回 0，表示磁盘尚未上报。
     */
    static long parseCapacity(String raw) {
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
        try {
            return (long) (Double.parseDouble(numeric.toString()) * 1000);
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    public static String queryString(Connection connection, String sql) throws Exception {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    public static int queryInt(Connection connection, String sql) throws Exception {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            return rs.next() ? rs.getInt(1) : -1;
        }
    }

    public static void execute(Connection connection, String sql) throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    /**
     * 轮询等待期望行数：Doris 导入在事务 publish 之后才可见，
     * close() 刚返回时立刻 select 可能读到 0 行，直接断言会偶发失败。
     */
    public static void awaitCount(final GenericContainer<?> container, final String database,
                                  final String table, int expected) {
        Await.untilEquals(database + "." + table + " 行数变为 " + expected,
                60_000L, 500L, expected, new Callable<Integer>() {
                    @Override
                    public Integer call() throws Exception {
                        try (Connection connection = openConnection(container, database)) {
                            return queryInt(connection, "SELECT COUNT(*) FROM " + table);
                        }
                    }
                });
    }
}