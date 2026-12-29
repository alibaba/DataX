package com.alibaba.datax.plugin.rdbms.util;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.ListUtil;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * refer:http://blog.csdn.net/ring0hx/article/details/6152528
 * <p/>
 */
public enum DataBaseType {
    MySql("mysql", "com.mysql.jdbc.Driver"),
    MariaDB("mysql", "org.mariadb.jdbc.Driver"),
    Tddl("mysql", "com.mysql.jdbc.Driver"),
    DRDS("drds", "com.mysql.jdbc.Driver"),
    Oracle("oracle", "oracle.jdbc.OracleDriver") {
        @Override
        public boolean hasSplitPk(List<String> columns, String splitPk) {
            // JDBC returns the exact name of a quoted identifier without the surrounding quotes.
            if (splitPk.length() >= 2 && splitPk.startsWith("\"") && splitPk.endsWith("\"")) {
                return columns.contains(splitPk.substring(1, splitPk.length() - 1));
            }
            return super.hasSplitPk(columns, splitPk);
        }
    },
    SQLServer("sqlserver", "com.microsoft.sqlserver.jdbc.SQLServerDriver"),
    PostgreSQL("postgresql", "org.postgresql.Driver"),
    PolarDBO("polardbo", "com.aliyun.polardb2.Driver"),
    RDBMS("rdbms", "com.alibaba.datax.plugin.rdbms.util.DataBaseType"),
    DB2("db2", "com.ibm.db2.jcc.DB2Driver"),
    ADB("adb","com.mysql.jdbc.Driver"),
    ADS("ads","com.mysql.jdbc.Driver"),
    ClickHouse("clickhouse", "ru.yandex.clickhouse.ClickHouseDriver"),
    KingbaseES("kingbasees", "com.kingbase8.Driver"),
    Oscar("oscar", "com.oscar.Driver"),
    OceanBase("oceanbase", "com.alipay.oceanbase.jdbc.Driver"),
    StarRocks("starrocks", "com.mysql.jdbc.Driver"),
    Sybase("sybase", "com.sybase.jdbc4.jdbc.SybDriver"),
    GaussDB("gaussdb", "org.opengauss.Driver"),
    Databend("databend", "com.databend.jdbc.DatabendDriver"),
    Doris("doris","com.mysql.jdbc.Driver"),
    YashanDB("yasdb", "com.yashandb.jdbc.Driver"),
    SQLite("sqlite", "org.sqlite.JDBC"),
    DuckDB("duckdb", "org.duckdb.DuckDBDriver");

    private String typeName;
    private String driverClassName;

    DataBaseType(String typeName, String driverClassName) {
        this.typeName = typeName;
        this.driverClassName = driverClassName;
    }

    public String getDriverClassName() {
        return this.driverClassName;
    }

    /**
     * 把 DataX 依赖的连接属性追加到 jdbcUrl 上，**用户在 jdbcUrl 里已经写过的同名属性一律让位**。
     * <p/>
     * 驱动对重复出现的属性取最后一个，所以旧实现「无脑追加」等于用户改不动这些属性：
     * 例如 mysql-connector-java 8.0.11/8.0.12 只认 zeroDateTimeBehavior=CONVERT_TO_NULL，
     * 用户即使在 jdbcUrl 里写对了，也会被追加在后面的 convertToNull 覆盖掉（见 issue #1071）。
     * <p/>
     * 判定口径：只比较属性名，大小写不敏感；**只要属性名出现就算已配置**，值为空（{@code key=}）
     * 也算，交给驱动自己去校验取值。
     */
    private static String appendMissingProperties(String jdbc, String suffix) {
        Set<String> configured = configuredPropertyNames(jdbc);
        StringBuilder missing = new StringBuilder();
        for (String property : suffix.split("&")) {
            String name = property.substring(0, property.indexOf('='));
            if (configured.contains(name.toLowerCase(Locale.ROOT))) {
                continue;
            }
            if (missing.length() > 0) {
                missing.append('&');
            }
            missing.append(property);
        }
        if (missing.length() == 0) {
            return jdbc;
        }
        return jdbc + (jdbc.contains("?") ? "&" : "?") + missing;
    }

    /**
     * 取 jdbcUrl 中第一个 {@code ?} 之后、用户已经写下的属性名集合（小写）。
     */
    private static Set<String> configuredPropertyNames(String jdbc) {
        int queryStart = jdbc.indexOf('?');
        if (queryStart < 0 || queryStart == jdbc.length() - 1) {
            return Collections.emptySet();
        }
        Set<String> names = new HashSet<String>();
        for (String segment : jdbc.substring(queryStart + 1).split("&")) {
            int valueStart = segment.indexOf('=');
            String name = (valueStart < 0 ? segment : segment.substring(0, valueStart)).trim();
            if (!name.isEmpty()) {
                names.add(name.toLowerCase(Locale.ROOT));
            }
        }
        return names;
    }

    /**
     * SQL Server 系 jdbcUrl 用<b>分号</b>分隔属性（{@code jdbc:sqlserver://host[\instance][:port];k=v;k=v}），
     * 与 mysql 的 {@code ?/&} 语法不同，故单独实现。口径与 {@link #appendMissingProperties} 一致：
     * 只比较属性名、大小写不敏感、值为空或裸键也算已配置，用户写过的一律让位。
     */
    private static String appendMissingSemicolonProperties(String jdbc, String suffix) {
        Set<String> configured = configuredSemicolonPropertyNames(jdbc);
        StringBuilder missing = new StringBuilder();
        for (String property : suffix.split(";")) {
            String name = property.substring(0, property.indexOf('='));
            if (configured.contains(name.toLowerCase(Locale.ROOT))) {
                continue;
            }
            if (missing.length() > 0) {
                missing.append(';');
            }
            missing.append(property);
        }
        if (missing.length() == 0) {
            return jdbc;
        }
        return jdbc + (jdbc.endsWith(";") ? "" : ";") + missing;
    }

    /**
     * 取 SQL Server jdbcUrl 中第一个 {@code ;} 之后、用户已经写下的属性名集合（小写）。
     */
    private static Set<String> configuredSemicolonPropertyNames(String jdbc) {
        int propStart = jdbc.indexOf(';');
        if (propStart < 0 || propStart == jdbc.length() - 1) {
            return Collections.emptySet();
        }
        Set<String> names = new HashSet<String>();
        for (String segment : jdbc.substring(propStart + 1).split(";")) {
            int valueStart = segment.indexOf('=');
            String name = (valueStart < 0 ? segment : segment.substring(0, valueStart)).trim();
            if (!name.isEmpty()) {
                names.add(name.toLowerCase(Locale.ROOT));
            }
        }
        return names;
    }

    public String appendJDBCSuffixForReader(String jdbc) {
        String result = jdbc;
        String suffix = null;
        switch (this) {
            case MySql:
            case MariaDB:
            case DRDS:
            case OceanBase:
                suffix = "yearIsDateType=false&zeroDateTimeBehavior=convertToNull&tinyInt1isBit=false&rewriteBatchedStatements=true";
                result = appendMissingProperties(jdbc, suffix);
                break;
            case Oracle:
            case YashanDB:
                break;
            case SQLServer:
                // mssql-jdbc 10.2+ 默认 encrypt=true，老服务器（未配 TLS 证书）会握手失败；
                // 默认补 encrypt=false 保留历史行为，用户已在 jdbcUrl 写 encrypt 则让位。
                suffix = "encrypt=false";
                result = appendMissingSemicolonProperties(jdbc, suffix);
                break;
            case DB2:
                break;
            case PostgreSQL:
            case PolarDBO:
                break;
            case ClickHouse:
                break;
            case RDBMS:
                break;
            case KingbaseES:
                break;
            case Oscar:
                break;
            case StarRocks:
                break;
            case GaussDB:
                break;
            case Doris:
                break;
            case Sybase:
                break;
            case SQLite:
                // 只读打开（SQLITE_OPEN_READONLY）：文件不存在直接报错而不是默默建空库，
                // 避免 jdbcUrl 路径配错时读到 0 行还报成功。用户已写 open_mode 则让位。
                // 日期按 TEXT 存取（xerial 默认把 setDate/setTimestamp 写成 epoch 毫秒，
                // 外部 sqlite3 工具无法读；框架读写两端都经同一套默认属性，TEXT 可互操作）。
                suffix = "open_mode=1&date_class=TEXT&date_string_format=yyyy-MM-dd HH:mm:ss";
                result = appendMissingProperties(jdbc, suffix);
                break;
            case DuckDB:
                // 只读连接：不创建/不修改库文件，且允许与其他只读进程并发打开同一文件；
                // 库文件不存在时只读模式直接报 IO Error（已实测）。
                // 注意：duckdb_jdbc 2.0.1.0 的 URL 属性用分号分隔（parsePropsFromUrl 只识别 ";"），
                // ?k=v 会被当成路径的一部分而静默失效（反编译 + 实测双重确认）。
                suffix = "duckdb.read_only=true";
                result = appendMissingSemicolonProperties(jdbc, suffix);
                break;
            default:
                throw DataXException.asDataXException(DBUtilErrorCode.UNSUPPORTED_TYPE, "unsupported database type.");
        }

        return result;
    }

    public String appendJDBCSuffixForWriter(String jdbc) {
        String result = jdbc;
        String suffix = null;
        switch (this) {
            case MySql:
                suffix = "yearIsDateType=false&zeroDateTimeBehavior=convertToNull&rewriteBatchedStatements=true&tinyInt1isBit=false";
                result = appendMissingProperties(jdbc, suffix);
                break;
            case MariaDB:
                // MariaDB 驱动 3.x 起移除了部分 MySQL 参数解析，但实测对未知属性宽容忽略；
                // 保持与 MySql 同一组默认值（实测 1.8.0 / 2.7.15 / 3.0.11 / 3.5.11 均可正常连接与批量写入）。
                suffix = "yearIsDateType=false&zeroDateTimeBehavior=convertToNull&rewriteBatchedStatements=true&tinyInt1isBit=false";
                result = appendMissingProperties(jdbc, suffix);
                break;
            case ADB:
                suffix = "yearIsDateType=false&zeroDateTimeBehavior=convertToNull&rewriteBatchedStatements=true&tinyInt1isBit=false";
                result = appendMissingProperties(jdbc, suffix);
                break;
            case DRDS:
                suffix = "yearIsDateType=false&zeroDateTimeBehavior=convertToNull";
                result = appendMissingProperties(jdbc, suffix);
                break;
            case Oracle:
            case YashanDB:
                break;
            case SQLServer:
                // 同 reader：默认补 encrypt=false 兼容 mssql-jdbc 10.2+ 的默认加密，用户已配置则让位。
                suffix = "encrypt=false";
                result = appendMissingSemicolonProperties(jdbc, suffix);
                break;
            case DB2:
                break;
            case PostgreSQL:
            case PolarDBO:
                break;
            case ClickHouse:
                break;
            case RDBMS:
                break;
            case Databend:
                break;
            case KingbaseES:
                break;
            case Oscar:
                break;
            case OceanBase:
                suffix = "yearIsDateType=false&zeroDateTimeBehavior=convertToNull&tinyInt1isBit=false&rewriteBatchedStatements=true";
                result = appendMissingProperties(jdbc, suffix);
                break;
            case Sybase:
                break;
            case GaussDB:
                break;
            case SQLite:
                // 写锁竞争时等待而不是立刻报 SQLITE_BUSY；多 task 并发写同一文件依赖此项。
                // 用户已写 busy_timeout 则让位。日期 TEXT 存取口径与 reader 一致。
                suffix = "busy_timeout=60000&date_class=TEXT&date_string_format=yyyy-MM-dd HH:mm:ss";
                result = appendMissingProperties(jdbc, suffix);
                break;
            case DuckDB:
                // 文件锁是进程级的，DataX 单进程内多 task 并发写无需额外参数。
                break;
            default:
                throw DataXException.asDataXException(DBUtilErrorCode.UNSUPPORTED_TYPE, "unsupported database type.");
        }

        return result;
    }

    /** Match the configured split key against JDBC metadata without rewriting the SQL identifier. */
    public boolean hasSplitPk(List<String> columns, String splitPk) {
        return ListUtil.valueToLowerCase(columns).contains(splitPk.toLowerCase(Locale.ROOT));
    }

    public String formatPk(String splitPk) {
        String result = splitPk;

        switch (this) {
            case MySql:
            case MariaDB:
            case Oracle:
            case YashanDB:
                if (splitPk.length() >= 2 && splitPk.startsWith("`") && splitPk.endsWith("`")) {
                    result = splitPk.substring(1, splitPk.length() - 1).toLowerCase(Locale.ROOT);
                }
                break;
            case SQLServer:
                if (splitPk.length() >= 2 && splitPk.startsWith("[") && splitPk.endsWith("]")) {
                    result = splitPk.substring(1, splitPk.length() - 1).toLowerCase(Locale.ROOT);
                }
                break;
            case DB2:
            case PostgreSQL:
            case PolarDBO:
            case KingbaseES:
            case Oscar:
                break;
            case GaussDB:
                break;
            case SQLite:
            case DuckDB:
                // 两者都用双引号引用标识符；大小写不敏感，与 MySql 分支同样剥壳后转小写
                if (splitPk.length() >= 2 && splitPk.startsWith("\"") && splitPk.endsWith("\"")) {
                    result = splitPk.substring(1, splitPk.length() - 1).toLowerCase(Locale.ROOT);
                }
                break;
            default:
                throw DataXException.asDataXException(DBUtilErrorCode.UNSUPPORTED_TYPE, "unsupported database type.");
        }

        return result;
    }


    public String quoteColumnName(String columnName) {
        String result = columnName;

        switch (this) {
            case MySql:
            case MariaDB:
                result = "`" + columnName.replace("`", "``") + "`";
                break;
            case Oracle:
            case YashanDB:
                break;
            case SQLServer:
                result = "[" + columnName + "]";
                break;
            case DB2:
            case PostgreSQL:
            case PolarDBO:
            case KingbaseES:
            case Oscar:
                break;
            case GaussDB:
                break;
            case SQLite:
            case DuckDB:
                result = "\"" + columnName.replace("\"", "\"\"") + "\"";
                break;
            default:
                throw DataXException.asDataXException(DBUtilErrorCode.UNSUPPORTED_TYPE, "unsupported database type");
        }

        return result;
    }

    public String quoteTableName(String tableName) {
        String result = tableName;

        switch (this) {
            case MySql:
            case MariaDB:
                result = "`" + tableName.replace("`", "``") + "`";
                break;
            case Oracle:
            case YashanDB:
                break;
            case SQLServer:
                break;
            case DB2:
                break;
            case PostgreSQL:
            case PolarDBO:
                break;
            case KingbaseES:
                break;
            case Oscar:
                break;
            case GaussDB:
                break;
            case SQLite:
            case DuckDB:
                result = "\"" + tableName.replace("\"", "\"\"") + "\"";
                break;
            default:
                throw DataXException.asDataXException(DBUtilErrorCode.UNSUPPORTED_TYPE, "unsupported database type");
        }

        return result;
    }

    private static Pattern mysqlPattern = Pattern.compile("jdbc:(mysql|mariadb)://(.+):\\d+/.+");
    private static Pattern oraclePattern = Pattern.compile("jdbc:oracle:thin:@(.+):\\d+:.+");

    /**
     * 注意：目前只实现了从 mysql/oracle 中识别出ip 信息.未识别到则返回 null.
     */
    public static String parseIpFromJdbcUrl(String jdbcUrl) {
        Matcher mysql = mysqlPattern.matcher(jdbcUrl);
        if (mysql.matches()) {
            return mysql.group(2);
        }
        Matcher oracle = oraclePattern.matcher(jdbcUrl);
        if (oracle.matches()) {
            return oracle.group(1);
        }
        return null;
    }
    public String getTypeName() {
        return typeName;
    }

    public void setTypeName(String typeName) {
        this.typeName = typeName;
    }

}
