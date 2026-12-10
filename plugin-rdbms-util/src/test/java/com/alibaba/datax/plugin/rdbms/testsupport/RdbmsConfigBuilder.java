package com.alibaba.datax.plugin.rdbms.testsupport;

import com.alibaba.datax.common.util.Configuration;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Reader/Writer 作业配置的流式拼装器（随 plugin-rdbms-util 的 test-jar 发布）。
 *
 * <p>Map 组装 + {@link Configuration#from(Map)} 序列化，转义交给 fastjson，
 * 避免手拼 JSON 字符串时引号/逗号/转义出错（列名或 where 里带特殊字符时尤其容易构造出坏配置）。</p>
 *
 * <p>Reader 与 Writer 的 connection 结构不同（reader 的 jdbcUrl 是数组，writer 是字符串），
 * 分别由 {@link #reader()} / {@link #writer()} 入口保证。</p>
 *
 * <p>用法：</p>
 * <pre>
 *   Configuration conf = RdbmsConfigBuilder.reader()
 *           .username("datax").password("datax_it_pwd")
 *           .jdbcUrl(container.getJdbcUrl()).table("t_probe")
 *           .columns("id", "name").where("id &gt;= 3")
 *           .build();
 * </pre>
 */
public final class RdbmsConfigBuilder {

    private final boolean readerMode;
    private final Map<String, Object> root = new LinkedHashMap<String, Object>();
    private String jdbcUrl;
    private final List<String> tables = new ArrayList<String>();
    private final List<String> querySqls = new ArrayList<String>();

    private RdbmsConfigBuilder(boolean readerMode) {
        this.readerMode = readerMode;
    }

    /** Reader 配置：connection.jdbcUrl 为数组，支持 querySql 模式。 */
    public static RdbmsConfigBuilder reader() {
        return new RdbmsConfigBuilder(true);
    }

    /** Writer 配置：connection.jdbcUrl 为字符串。 */
    public static RdbmsConfigBuilder writer() {
        return new RdbmsConfigBuilder(false);
    }

    public RdbmsConfigBuilder username(String username) {
        root.put("username", username);
        return this;
    }

    public RdbmsConfigBuilder password(String password) {
        root.put("password", password);
        return this;
    }

    public RdbmsConfigBuilder jdbcUrl(String jdbcUrl) {
        this.jdbcUrl = jdbcUrl;
        return this;
    }

    public RdbmsConfigBuilder table(String table) {
        this.tables.add(table);
        return this;
    }

    public RdbmsConfigBuilder tables(String... tables) {
        this.tables.addAll(Arrays.asList(tables));
        return this;
    }

    public RdbmsConfigBuilder columns(String... columns) {
        root.put("column", Arrays.asList(columns));
        return this;
    }

    public RdbmsConfigBuilder columns(List<String> columns) {
        root.put("column", new ArrayList<String>(columns));
        return this;
    }

    /** Reader：where 过滤条件。 */
    public RdbmsConfigBuilder where(String where) {
        requireReaderMode("where");
        root.put("where", where);
        return this;
    }

    /** Reader：切分主键。 */
    public RdbmsConfigBuilder splitPk(String splitPk) {
        requireReaderMode("splitPk");
        root.put("splitPk", splitPk);
        return this;
    }

    /** Reader：querySql 模式（与 table/column/where 互斥，由 DataX 校验）。 */
    public RdbmsConfigBuilder querySql(String querySql) {
        requireReaderMode("querySql");
        this.querySqls.add(querySql);
        return this;
    }

    /** Reader：JDBC fetchSize。 */
    public RdbmsConfigBuilder fetchSize(int fetchSize) {
        requireReaderMode("fetchSize");
        root.put("fetchSize", fetchSize);
        return this;
    }

    /** 把「生成非法 writer 配置、运行期才被 DataX 拒绝」提前到拼装期。 */
    private void requireReaderMode(String key) {
        if (!readerMode) {
            throw new IllegalStateException(key + " 是 reader 专属配置，writer() 模式不支持");
        }
    }

    /** Writer：insert/update/replace（各库方言不同）。 */
    public RdbmsConfigBuilder writeMode(String writeMode) {
        root.put("writeMode", writeMode);
        return this;
    }

    public RdbmsConfigBuilder batchSize(int batchSize) {
        root.put("batchSize", batchSize);
        return this;
    }

    public RdbmsConfigBuilder preSql(String... preSql) {
        root.put("preSql", Arrays.asList(preSql));
        return this;
    }

    public RdbmsConfigBuilder postSql(String... postSql) {
        root.put("postSql", Arrays.asList(postSql));
        return this;
    }

    public RdbmsConfigBuilder session(String... session) {
        root.put("session", Arrays.asList(session));
        return this;
    }

    /** 任意顶层键（如 mongodb 的 sslMode、writer 的 emptyAsNull 等插件私有配置）。 */
    public RdbmsConfigBuilder set(String key, Object value) {
        root.put(key, value);
        return this;
    }

    public Configuration build() {
        if (jdbcUrl == null) {
            throw new IllegalStateException("jdbcUrl 未设置");
        }
        Map<String, Object> connection = new LinkedHashMap<String, Object>();
        // reader 的 jdbcUrl 是数组、writer 是字符串——与 CommonRdbmsReader/Writer 的解析一致
        connection.put("jdbcUrl", readerMode ? Arrays.asList(jdbcUrl) : jdbcUrl);
        if (!querySqls.isEmpty()) {
            connection.put("querySql", new ArrayList<String>(querySqls));
        }
        if (!tables.isEmpty()) {
            connection.put("table", new ArrayList<String>(tables));
        }
        Map<String, Object> result = new LinkedHashMap<String, Object>(root);
        result.put("connection", Arrays.asList(connection));
        return Configuration.from(result);
    }
}