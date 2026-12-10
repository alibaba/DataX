package com.alibaba.datax.testsupport.containers;

import org.testcontainers.containers.MariaDBContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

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
}