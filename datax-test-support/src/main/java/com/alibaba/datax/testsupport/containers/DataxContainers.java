package com.alibaba.datax.testsupport.containers;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MariaDBContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

/**
 * 统一钉版本、钉连接参数的数据库容器工厂。
 *
 * <p>连接参数漏一项就会出现时区偏移、SSL 握手失败或
 * 「容器半死时用例挂到 job 超时」这类难排查的问题，工厂统一保证：</p>
 * <ul>
 *   <li>版本钉死补丁号，避免浮动 tag 在小版本间改变初始化行为；</li>
 *   <li>utf8mb4 + mysql_native_password：老驱动（5.1.x）可连 MySQL 8；</li>
 *   <li>useSSL=false / allowPublicKeyRetrieval / serverTimezone=UTC / characterEncoding=utf8；</li>
 *   <li>socketTimeout=60s / connectTimeout=30s：DataX 默认 socketTimeout 为 172800s，
 *       容器变慢或半死时用例会一直挂到 job 超时，显式收紧让失败快速可见。</li>
 * </ul>
 *
 * <p>返回的容器尚未 start()，由 {@code @Container} / {@code @Testcontainers} 或调用方管理生命周期。</p>
 */
public final class DataxContainers {

    public static final String MYSQL_IMAGE = "mysql:8.0.36";
    public static final String MARIADB_IMAGE = "mariadb:10.11";
    public static final String POSTGRESQL_IMAGE = "postgres:14.15";

    /**
     * openGauss 官方镜像（版本钉死；3.x/5.x/7.x 用于 GaussDB 插件回归矩阵）。
     *
     * <p>7.x 用 RC2.B015 而不是更新的 RC3.B025：后者镜像（含 latest）缺少
     * {@code libopenblas.so.0}，gaussdb 进程在初始化阶段就无法启动。</p>
     */
    public static final String OPENGAUSS_3X_IMAGE = "opengauss/opengauss:3.1.0";
    public static final String OPENGAUSS_5X_IMAGE = "opengauss/opengauss:5.0.0";
    public static final String OPENGAUSS_7X_IMAGE = "opengauss/opengauss:7.0.0-RC2.B015";

    /**
     * KingbaseES 社区镜像（if010，版本钉死；V8R6 / V9 用于 KingbaseES 插件回归矩阵）。
     * 镜像内置试用 license，仅限开发测试；entrypoint 默认 oracle 兼容模式 + 大小写不敏感。
     */
    public static final String KINGBASEES_V8_IMAGE = "if010/kingbase:v008r006c008b0014";
    public static final String KINGBASEES_V9_IMAGE = "if010/kingbase:v009r001c001b0025";

    /**
     * Greenplum 6 单节点镜像（adbpgwriter 集成测试，版本钉死补丁号）。
     * ADB PG 6.x 与 Greenplum 6 同内核谱系（PG 9.4），且无公开 ADB PG 镜像。
     * 不能用原生 postgres 镜像代替：adb4pgclient SDK 建连时无条件执行
     * GP 专有 SET gp_autostats_mode / optimizer，原生 PG 直接拒绝。
     * 镜像预初始化集群，启动约 2s；gpadmin trust 免密（pg_hba 0.0.0.0/0 trust）。
     * 来源：https://github.com/andruche/docker-greenplum
     */
    public static final String GREENPLUM_IMAGE = "andruche/greenplum:6.25.3";

    /** openGauss 容器内固定端口。 */
    public static final int OPENGAUSS_PORT = 5432;
    /** 官方镜像 entrypoint 自动创建的普通账号（初始用户 omm 不允许远程连接）。 */
    public static final String OPENGAUSS_USERNAME = "gaussdb";
    /** 满足 openGauss 密码复杂度要求（大小写/数字/特殊字符，长度 8+）。 */
    public static final String OPENGAUSS_PASSWORD = "Datax@Pass123";
    public static final String OPENGAUSS_DATABASE = "postgres";

    /** KingbaseES 容器内固定端口。 */
    public static final int KINGBASEES_PORT = 54321;
    /** entrypoint 默认超级用户（DB_USER 默认值）。 */
    public static final String KINGBASEES_USERNAME = "system";
    /** 经 DB_PASSWORD 环境变量传给 initdb，满足密码复杂度要求。 */
    public static final String KINGBASEES_PASSWORD = "DataxTest123";
    /** initdb 默认创建的普通库（另有 kingbase/security 等系统库）。 */
    public static final String KINGBASEES_DATABASE = "test";
    /** 兼容模式（initdb --dbmode，建库时固定）：oracle 兼容 / pg 兼容。 */
    public static final String KINGBASEES_DB_MODE_ORACLE = "oracle";
    public static final String KINGBASEES_DB_MODE_PG = "pg";

    /** 统一测试账号：消费方请引用常量，避免与工厂默认值漂移。 */
    public static final String USERNAME = "datax";
    public static final String PASSWORD = "datax123";

    private DataxContainers() {
    }

    /**
     * MySQL 8.0.36，统一账号 {@link #USERNAME}/{@link #PASSWORD}。
     *
     * @param database 初始库名（容器启动时自动创建）
     */
    public static MySQLContainer<?> mysql(String database) {
        return mysql(database, USERNAME, PASSWORD);
    }

    /** 同 {@link #mysql(String)}，账号可定制（如验证权限路径）。 */
    public static MySQLContainer<?> mysql(String database, String username, String password) {
        return new MySQLContainer<>(MYSQL_IMAGE)
                .withDatabaseName(database)
                .withUsername(username)
                .withPassword(password)
                .withCommand("--character-set-server=utf8mb4",
                        "--default-authentication-plugin=mysql_native_password")
                .withUrlParam("useSSL", "false")
                .withUrlParam("allowPublicKeyRetrieval", "true")
                .withUrlParam("serverTimezone", "UTC")
                .withUrlParam("characterEncoding", "utf8")
                .withUrlParam("socketTimeout", "60000")
                .withUrlParam("connectTimeout", "30000");
    }

    /**
     * MariaDB 10.11（LTS），统一账号 {@link #USERNAME}/{@link #PASSWORD}。
     *
     * <p>getJdbcUrl() 返回 jdbc:mariadb:// 前缀（mariadb-java-client 3.x 只认该前缀）。
     * 连接参数与 MySQL 工厂同口径：utf8 / 收紧超时，避免容器半死时用例挂到 job 超时。</p>
     */
    public static MariaDBContainer<?> mariadb(String database) {
        return mariadb(database, USERNAME, PASSWORD);
    }

    /** 同 {@link #mariadb(String)}，账号可定制。 */
    public static MariaDBContainer<?> mariadb(String database, String username, String password) {
        return new MariaDBContainer<>(DockerImageName.parse(MARIADB_IMAGE))
                .withDatabaseName(database)
                .withUsername(username)
                .withPassword(password)
                .withCommand("--character-set-server=utf8mb4")
                .withUrlParam("useSSL", "false")
                .withUrlParam("characterEncoding", "utf8")
                .withUrlParam("socketTimeout", "60000")
                .withUrlParam("connectTimeout", "30000");
    }

    /**
     * openGauss 容器（官方镜像，镜像 tag 由调用方指定，如 {@link #OPENGAUSS_3X_IMAGE}）。
     *
     * <p>官方镜像要求 privileged 运行；entrypoint 会先起临时 server 完成初始化
     * （建库/建 gaussdb 账号）再停掉临时 server、重启正式进程。临时 server 也会监听
     * 端口，因此不能只等端口就绪（会在认证阶段被正在切换的临时 server 断开）；
     * 这里等 entrypoint 的初始化完成日志，调用方再用连接探针等到正式 server 可鉴权。
     * 首次启动可能需要 1 分钟以上，启动超时放宽到 5 分钟。</p>
     *
     * <p>测试统一连默认存在的 postgres 库、账号
     * {@link #OPENGAUSS_USERNAME}/{@link #OPENGAUSS_PASSWORD}（entrypoint 在
     * 非 postgres 默认库初始化时自动创建）。</p>
     */
    public static GenericContainer<?> openGauss(String image) {
        return new GenericContainer<>(DockerImageName.parse(image))
                .withExposedPorts(OPENGAUSS_PORT)
                .withPrivilegedMode(true)
                .withEnv("GS_PASSWORD", OPENGAUSS_PASSWORD)
                .waitingFor(Wait.forLogMessage(".*init process complete; ready for start up.*", 1)
                        .withStartupTimeout(Duration.ofMinutes(5)));
    }

    /** openGauss 测试用 JDBC URL（jdbc:opengauss://，与 DataBaseType.GaussDB 一致）。 */
    public static String openGaussJdbcUrl(GenericContainer<?> container) {
        return "jdbc:opengauss://" + container.getHost() + ":"
                + container.getMappedPort(OPENGAUSS_PORT) + "/" + OPENGAUSS_DATABASE;
    }

    /**
     * KingbaseES 容器（if010 社区镜像，镜像 tag 由调用方指定，如 {@link #KINGBASEES_V8_IMAGE}）。
     *
     * <p>entrypoint 先 initdb（默认 oracle 兼容模式 + 大小写不敏感，超级用户
     * {@link #KINGBASEES_USERNAME}，密码经 DB_PASSWORD 传入）再 sys_ctl start；
     * initdb 阶段不监听端口，等端口就绪即可，调用方再用连接探针等到可鉴权。
     * 首次启动含 initdb 约需 30 秒，启动超时放宽到 5 分钟。entrypoint 末尾的
     * sudo/cron setup 在受限容器里会报 pam_open_session 错误，不影响数据库启动。</p>
     *
     * <p>测试统一连 initdb 默认创建的 {@link #KINGBASEES_DATABASE} 库。</p>
     */
    public static GenericContainer<?> kingbaseES(String image) {
        return kingbaseES(image, KINGBASEES_DB_MODE_ORACLE);
    }

    /**
     * 同 {@link #kingbaseES(String)}，兼容模式可指定（{@link #KINGBASEES_DB_MODE_ORACLE}
     * / {@link #KINGBASEES_DB_MODE_PG}，经 DB_MODE 传给 initdb，建库时固定）。
     *
     * <p>pg 模式必须同时关 ENABLE_CI：entrypoint 默认 --enable-ci（大小写不敏感）
     * 仅 oracle 模式可用，pg 模式下 initdb 直接报错退出（已实测）。</p>
     */
    public static GenericContainer<?> kingbaseES(String image, String dbMode) {
        GenericContainer<?> container = new GenericContainer<>(DockerImageName.parse(image))
                .withExposedPorts(KINGBASEES_PORT)
                .withEnv("DB_PASSWORD", KINGBASEES_PASSWORD)
                .withEnv("DB_MODE", dbMode);
        if (KINGBASEES_DB_MODE_PG.equalsIgnoreCase(dbMode)) {
            container.withEnv("ENABLE_CI", "no");
        }
        return container.waitingFor(Wait.forListeningPort()
                .withStartupTimeout(Duration.ofMinutes(5)));
    }

    /** KingbaseES 测试用 JDBC URL（jdbc:kingbase8://，与 DataBaseType.KingbaseES 一致）。 */
    public static String kingbaseESJdbcUrl(GenericContainer<?> container) {
        return "jdbc:kingbase8://" + container.getHost() + ":"
                + container.getMappedPort(KINGBASEES_PORT) + "/" + KINGBASEES_DATABASE;
    }

    /**
     * PostgreSQL 14.15，统一账号 {@link #USERNAME}/{@link #PASSWORD}，不带额外 url 参数。
     *
     * <p>Writer 的 insert 路径需要 {@link #postgresWriter(String)}
     * （stringtype=unspecified）；upsert 等显式 ?::type 转型路径则应保持本方法的裸 url。</p>
     */
    public static PostgreSQLContainer<?> postgres(String database) {
        return postgres(database, USERNAME, PASSWORD);
    }

    /** 同 {@link #postgres(String)}，账号可定制。 */
    public static PostgreSQLContainer<?> postgres(String database, String username, String password) {
        return new PostgreSQLContainer<>(POSTGRESQL_IMAGE)
                .withDatabaseName(database)
                .withUsername(username)
                .withPassword(password);
    }

    /**
     * Writer insert 路径专用：附加 stringtype=unspecified。
     *
     * <p>CommonRdbmsWriter 对数值/布尔列统一走 PreparedStatement#setString，
     * 而 pgjdbc 默认把 String 参数按 varchar 发送，PostgreSQL 不允许 varchar 隐式赋给
     * bigint/double precision/boolean 列，会报 "... but expression is of type character varying"。
     * 真实作业配置同样如此。upsert（?::type 显式转型）路径不需要、也不应带此参数。</p>
     */
    public static PostgreSQLContainer<?> postgresWriter(String database) {
        return postgres(database).withUrlParam("stringtype", "unspecified");
    }

    /**
     * 指定镜像的 PostgreSQL 容器（如 postgres:9.4 版本门禁），账号统一
     * {@link #USERNAME}/{@link #PASSWORD}。
     *
     * <p>非官方 postgres 镜像（如 postgis）的兼容校验发生在 PostgreSQLContainer
     * <b>构造器内</b>，拿到成品容器后无法补救，请用
     * {@link #postgres(DockerImageName, String)} 重载并先自行
     * {@code asCompatibleSubstituteFor("postgres")}。</p>
     */
    public static PostgreSQLContainer<?> postgres(String image, String database) {
        return postgres(DockerImageName.parse(image), database);
    }

    /**
     * 指定镜像（DockerImageName 形式）的 PostgreSQL 容器。非官方镜像的兼容声明
     * 必须在传入前完成，例如 postgis：
     * <pre>
     *   DataxContainers.postgres(
     *           DockerImageName.parse("postgis/postgis:14-3.3")
     *                   .asCompatibleSubstituteFor("postgres"),
     *           DATABASE)
     *           .withUrlParam("stringtype", "unspecified");
     * </pre>
     */
    public static PostgreSQLContainer<?> postgres(DockerImageName image, String database) {
        return new PostgreSQLContainer<>(image)
                .withDatabaseName(database)
                .withUsername(USERNAME)
                .withPassword(PASSWORD);
    }

    /** Greenplum 容器内固定端口（master）。 */
    public static final int GREENPLUM_PORT = 5432;
    /** 镜像内置超级用户，trust 免密。 */
    public static final String GREENPLUM_USERNAME = "gpadmin";
    /** 镜像 initdb 默认库。 */
    public static final String GREENPLUM_DATABASE = "postgres";

    /**
     * Greenplum 6 单节点容器（未 start()，由 {@code @Container} 管理生命周期）。
     * 集群已在镜像构建期预初始化，启动快；但<b>端口监听早于 master 完成启动</b>
     * （过早连接会报 "the database system is starting up"），调用方应在
     * setUp 里轮询 JDBC 直到可用。JDBC 连接用 {@link #GREENPLUM_USERNAME}，
     * 密码任意（trust）。
     */
    public static GenericContainer<?> greenplum() {
        return new GenericContainer<>(DockerImageName.parse(GREENPLUM_IMAGE))
                .withExposedPorts(GREENPLUM_PORT)
                .waitingFor(Wait.forListeningPort()
                        .withStartupTimeout(Duration.ofSeconds(90)));
    }

    /** Greenplum 测试用 JDBC URL（标准 postgresql 协议）。 */
    public static String greenplumJdbcUrl(GenericContainer<?> container) {
        return "jdbc:postgresql://" + container.getHost() + ":"
                + container.getMappedPort(GREENPLUM_PORT) + "/" + GREENPLUM_DATABASE;
    }
}