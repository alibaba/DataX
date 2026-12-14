package com.alibaba.datax.testsupport.containers;

import com.alibaba.datax.testsupport.util.Await;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.Callable;

/**
 * OceanBase CE 测试容器（社区版 all-in-one 镜像，单 observer + 内置 test 租户）。
 *
 * <p><b>镜像与模式</b>：{@code oceanbase/oceanbase-ce:4.3.5-lts}，{@code MODE=mini}
 * 最小规格（CI 内存有限）。镜像自带 MySQL 模式租户 {@code test}，root 密码由
 * {@code OB_TENANT_PASSWORD} 注入；boot 脚本在日志打出 {@code boot success!} 后
 * 租户密码才真正生效，因此用该日志做等待条件（Podman 4.3 不解析镜像 HEALTHCHECK，
 * 与 {@link DorisContainer} 同口径），再用 {@link #awaitTenantReady} 轮询到可查询。</p>
 *
 * <p><b>账号形态</b>：直连 observer（无 obproxy），用户名须带租户后缀 {@code user@test}。
 * 测试夹具用 root@test 建库建用户；connection 级账号用例建 {@code u1@test}/{@code u2@test}
 * 并只授予各自库的权限，验证「不同 connection 用不同账号」。</p>
 *
 * <p><b>启动耗时</b>：mini 模式 bootstrap 约 1-3 分钟（实测本机 ~50s），
 * startupTimeout 给到 8 分钟；无 Docker 时由消费方的
 * {@code @Testcontainers(disabledWithoutDocker = true)} 自动跳过。</p>
 */
public final class OceanBaseContainer {

    /** 钉 LTS 补丁版本，避免浮动 tag 改变 boot 行为。 */
    public static final String IMAGE = "oceanbase/oceanbase-ce:4.3.5-lts";

    /** observer SQL 端口（容器内固定，宿主随机映射）。 */
    public static final int SQL_CONTAINER_PORT = 2881;

    /** 内置 MySQL 模式租户名。 */
    public static final String TENANT = "test";

    /** root@test 的密码（boot 脚本按 OB_TENANT_PASSWORD 设置）。 */
    public static final String ROOT_PASSWORD = "datax_it_root";

    private OceanBaseContainer() {
    }

    /**
     * 未 start() 的容器：MODE=mini + 随机端口映射 + boot success 日志等待。
     * 生命周期由 {@code @Container}/{@code @Testcontainers} 或调用方管理。
     */
    public static GenericContainer<?> newContainer() {
        return new GenericContainer<>(DockerImageName.parse(IMAGE))
                .withExposedPorts(SQL_CONTAINER_PORT)
                .withEnv("MODE", "mini")
                .withEnv("OB_TENANT_PASSWORD", ROOT_PASSWORD)
                // observer 线程数远超默认 cgroup pids.max（与 Doris BE 同类问题）
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPidsLimit(65536L))
                .waitingFor(Wait.forLogMessage(".*boot success!.*", 1)
                        .withStartupTimeout(Duration.ofMinutes(8)));
    }

    /** 宿主机映射后的 SQL 端口。 */
    public static int mappedSqlPort(GenericContainer<?> container) {
        return container.getMappedPort(SQL_CONTAINER_PORT);
    }

    /**
     * 测试 JVM 用的 jdbc:mysql:// 地址（OceanBase MySQL 租户兼容 MySQL 协议；
     * reader/writer 内部会按需改写为 jdbc:oceanbase:）。收紧超时，容器半死时快速失败。
     */
    public static String jdbcUrl(GenericContainer<?> container, String database) {
        return "jdbc:mysql://127.0.0.1:" + mappedSqlPort(container) + "/" + database
                + "?useSSL=false&allowPublicKeyRetrieval=true"
                + "&serverTimezone=UTC&characterEncoding=utf8"
                + "&socketTimeout=60000&connectTimeout=30000";
    }

    /** root@test 管理连接（建库/建用户/授权/核对落库结果）。 */
    public static Connection openRootConnection(GenericContainer<?> container) throws Exception {
        return openConnection(container, "oceanbase", "root@" + TENANT, ROOT_PASSWORD);
    }

    /** 指定账号连接（用户名须带 @test 租户后缀）。 */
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
     * boot success 日志只保证脚本跑完；租户可查询可能再晚几秒。
     * 轮询 root@test 直到 SELECT 1 成功，失败信息带最后一次观测。
     */
    public static void awaitTenantReady(final GenericContainer<?> container) {
        Await.until("OceanBase test 租户可查询", 120_000L, 2000L, new Callable<Boolean>() {
            @Override
            public Boolean call() throws Exception {
                try (Connection connection = openRootConnection(container);
                     Statement statement = connection.createStatement()) {
                    statement.executeQuery("SELECT 1").close();
                    return true;
                }
            }
        });
    }
}