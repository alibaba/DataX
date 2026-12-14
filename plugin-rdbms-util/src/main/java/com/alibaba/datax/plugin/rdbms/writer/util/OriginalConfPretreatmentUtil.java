package com.alibaba.datax.plugin.rdbms.writer.util;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.ListUtil;
import com.alibaba.datax.plugin.rdbms.util.*;
import com.alibaba.datax.plugin.rdbms.writer.Constant;
import com.alibaba.datax.plugin.rdbms.writer.Key;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;

public final class OriginalConfPretreatmentUtil {
    private static final Logger LOG = LoggerFactory
            .getLogger(OriginalConfPretreatmentUtil.class);

    public static DataBaseType DATABASE_TYPE;

//    public static void doPretreatment(Configuration originalConfig) {
//        doPretreatment(originalConfig,null);
//    }

    public static void doPretreatment(Configuration originalConfig, DataBaseType dataBaseType) {
        // 校验 username/password（外层一对 或 每个 connection 内一对，二选一、须成对），
        // 并把生效账号物化到 connection[i]，供 preSql/探列/切分全链路读取
        CredentialUtil.validateAndMaterialize(originalConfig);

        doCheckBatchSize(originalConfig);

        simplifyConf(originalConfig);

        // issue #230：表结构校验（dealColumnConf 会发 select * from <table> where 1=2 探表）
        // 原本发生在 preSql 之前，导致「用 preSql 建目标表」的合理用法在 init 阶段就因表不存在而失败。
        // 这里把 preSql 的执行提前到探表之前，使「先建表再校验/写入」成立。
        // 守卫①：dryRun 是只读预检（MysqlWriter.Job.preCheck 会复用 init()），绝不能执行 preSql（可能是 DDL/DML）。
        boolean isDryRun = originalConfig.getBool(Key.DRYRUN, false);
        if (!isDryRun) {
            executePreSqlBeforeCheck(originalConfig, dataBaseType);
        }

        dealColumnConf(originalConfig);
        dealWriteMode(originalConfig, dataBaseType);
    }

    /**
     * 在探表校验之前执行 preSql（issue #230）。
     *
     * <p>单表与多表统一处理：逐 connection、逐 table 用 {@code @table} 占位符渲染后执行。
     * 多表场景下所有表的 preSql 在 job 级串行执行（这是方案 A 相对原 per-task 执行的既定行为变化）。
     *
     * <p>执行完毕后从配置移除 {@link Key#PRE_SQL}，避免后续 {@code Job.prepare}（单表）与
     * {@code Task.prepare}（多表，经 doSplit 渲染为空列表）重复执行。配置扁平化（提取 jdbcUrl/table、
     * 移除 connection）仍留在 {@code Job.prepare}，因为 doSplit 单表分支依赖它，且 dealColumnConf 需要 connection[0]。
     */
    private static void executePreSqlBeforeCheck(Configuration originalConfig, DataBaseType dataBaseType) {
        List<String> preSqls = originalConfig.getList(Key.PRE_SQL, String.class);
        if (null == preSqls || preSqls.isEmpty()) {
            return;
        }

        String username;
        String password;

        List<Object> connections = originalConfig.getList(Constant.CONN_MARK, Object.class);
        for (Object conn : connections) {
            Configuration connConf = Configuration.from(conn.toString());
            String jdbcUrl = connConf.getString(Key.JDBC_URL);
            // 生效账号已物化到 connection[i]
            username = connConf.getString(Key.USERNAME);
            password = connConf.getString(Key.PASSWORD);
            List<String> tables = connConf.getList(Key.TABLE, String.class);

            Connection connection = null;
            try {
                connection = DBUtil.getConnection(dataBaseType, jdbcUrl, username, password);
                for (String table : tables) {
                    List<String> renderedPreSqls = WriterUtil.renderPreOrPostSqls(preSqls, table);
                    if (null != renderedPreSqls && !renderedPreSqls.isEmpty()) {
                        LOG.info("Begin to execute preSqls before column check:[{}]. context info:{}.",
                                StringUtils.join(renderedPreSqls, ";"), jdbcUrl);
                        WriterUtil.executeSqls(connection, renderedPreSqls, jdbcUrl, dataBaseType);
                    }
                }
            } finally {
                DBUtil.closeDBResources(null, null, connection);
            }
        }

        // 已执行，移除以防 prepare/task 重复执行
        originalConfig.remove(Key.PRE_SQL);
    }

    public static void doCheckBatchSize(Configuration originalConfig) {
        // 检查batchSize 配置（选填，如果未填写，则设置为默认值）
        int batchSize = originalConfig.getInt(Key.BATCH_SIZE, Constant.DEFAULT_BATCH_SIZE);
        if (batchSize < 1) {
            throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE, String.format(
                    "您的batchSize配置有误. 您所配置的写入数据库表的 batchSize:%s 不能小于1. 推荐配置范围为：[100-1000], 该值越大, 内存溢出可能性越大. 请检查您的配置并作出修改.",
                    batchSize));
        }

        originalConfig.set(Key.BATCH_SIZE, batchSize);
    }

    public static void simplifyConf(Configuration originalConfig) {
        List<Object> connections = originalConfig.getList(Constant.CONN_MARK,
                Object.class);

        int tableNum = 0;

        for (int i = 0, len = connections.size(); i < len; i++) {
            Configuration connConf = Configuration.from(connections.get(i).toString());

            String jdbcUrl = connConf.getString(Key.JDBC_URL);
            if (StringUtils.isBlank(jdbcUrl)) {
                throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE, "您未配置的写入数据库表的 jdbcUrl.");
            }

            jdbcUrl = DATABASE_TYPE.appendJDBCSuffixForWriter(jdbcUrl);
            originalConfig.set(String.format("%s[%d].%s", Constant.CONN_MARK, i, Key.JDBC_URL),
                    jdbcUrl);

            List<String> tables = connConf.getList(Key.TABLE, String.class);

            if (null == tables || tables.isEmpty()) {
                throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                        "您未配置写入数据库表的表名称. 根据配置DataX找不到您配置的表. 请检查您的配置并作出修改.");
            }

            // 对每一个connection 上配置的table 项进行解析
            List<String> expandedTables = TableExpandUtil
                    .expandTableConf(DATABASE_TYPE, tables);

            if (null == expandedTables || expandedTables.isEmpty()) {
                throw DataXException.asDataXException(DBUtilErrorCode.CONF_ERROR,
                        "您配置的写入数据库表名称错误. DataX找不到您配置的表，请检查您的配置并作出修改.");
            }

            tableNum += expandedTables.size();

            originalConfig.set(String.format("%s[%d].%s", Constant.CONN_MARK,
                    i, Key.TABLE), expandedTables);
        }

        originalConfig.set(Constant.TABLE_NUMBER_MARK, tableNum);
    }

    public static void dealColumnConf(Configuration originalConfig, ConnectionFactory connectionFactory, String oneTable) {
        List<String> userConfiguredColumns = originalConfig.getList(Key.COLUMN, String.class);
        if (null == userConfiguredColumns || userConfiguredColumns.isEmpty()) {
            throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                    "您的配置文件中的列配置信息有误. 因为您未配置写入数据库表的列名称，DataX获取不到列信息. 请检查您的配置并作出修改.");
        } else {
            boolean isPreCheck = originalConfig.getBool(Key.DRYRUN, false);
            List<String> allColumns;
            if (isPreCheck){
                allColumns = DBUtil.getTableColumnsByConn(DATABASE_TYPE,connectionFactory.getConnecttionWithoutRetry(), oneTable, connectionFactory.getConnectionInfo());
            }else{
                allColumns = DBUtil.getTableColumnsByConn(DATABASE_TYPE,connectionFactory.getConnecttion(), oneTable, connectionFactory.getConnectionInfo());
            }

            LOG.info("table:[{}] all columns:[\n{}\n].", oneTable,
                    StringUtils.join(allColumns, ","));

            if (1 == userConfiguredColumns.size() && "*".equals(userConfiguredColumns.get(0))) {
                LOG.warn("您的配置文件中的列配置信息存在风险. 因为您配置的写入数据库表的列为*，当您的表字段个数、类型有变动时，可能影响任务正确性甚至会运行出错。请检查您的配置并作出修改.");

                // 回填其值，需要以 String 的方式转交后续处理
                originalConfig.set(Key.COLUMN, allColumns);
            } else if (userConfiguredColumns.size() > allColumns.size()) {
                throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                        String.format("您的配置文件中的列配置信息有误. 因为您所配置的写入数据库表的字段个数:%s 大于目的表的总字段总个数:%s. 请检查您的配置并作出修改.",
                                userConfiguredColumns.size(), allColumns.size()));
            } else {
                // 确保用户配置的 column 不重复
                ListUtil.makeSureNoValueDuplicate(userConfiguredColumns, false);
                // SQL Server 关键字/含空白列名在探测 SQL 中需加 [ ] 转义，否则 select key from t 直接语法错
                List<String> probeColumns = userConfiguredColumns;
                if (DATABASE_TYPE == DataBaseType.SQLServer) {
                    probeColumns = new ArrayList<String>(userConfiguredColumns.size());
                    for (String column : userConfiguredColumns) {
                        probeColumns.add(sqlServerQuoteColumn(column));
                    }
                }
                Connection connection = null;
                try {
                    connection = connectionFactory.getConnecttion();
                    // 检查列是否都为数据库表中正确的列（通过执行一次 select column from table 进行判断）
                    DBUtil.getColumnMetaData(connection, oneTable,StringUtils.join(probeColumns, ","));
                } finally {
                    DBUtil.closeDBResources(null, connection);
                }

            }
        }
    }

    /**
     * SQL Server 探测 SQL 的列名转义：命中 T-SQL 关键字或含空白时加 [ ]，已带 [ ] 的原样保留。
     * 仅用于拼接探测 SQL，不回写用户配置。
     */
    private static String sqlServerQuoteColumn(String columnName) {
        if (columnName == null || columnName.isEmpty()) {
            return columnName;
        }
        if (columnName.startsWith("[") && columnName.endsWith("]")) {
            return columnName;
        }
        boolean hasWhitespace = columnName.indexOf(' ') >= 0
                || columnName.indexOf('\t') >= 0 || columnName.indexOf('\n') >= 0;
        if (hasWhitespace || SQLSERVER_KEYWORD_SET.contains(columnName.toUpperCase())) {
            return "[" + columnName + "]";
        }
        return columnName;
    }

    /** T-SQL 保留关键字（Microsoft 官方保留字列表，另含 NULL）。 */
    private static final String SQLSERVER_KEYWORDS =
            "ADD,ALL,ALTER,AND,INVOKE,ANY,AS,ASC,AUTHORIZATION,BACKUP,BEGIN,BETWEEN,BREAK,BROWSE,BULK,BY,CASCADE,CASE,CHECK,CHECKPOINT,CLOSE,CLUSTERED,COALESCE,COLLATE,COLUMN,COMMIT,COMPUTE,CONSTRAINT,CONTAINS,CONTAINSTABLE,CONTINUE,CONVERT,CREATE,CROSS,CURRENT,CURRENT_DATE,CURRENT_TIME,CURRENT_TIMESTAMP,CURRENT_USER,CURSOR,DATABASE,DBCC,DEALLOCATE,DECLARE,DEFAULT,DELETE,DENY,DESC,DISK,DISTINCT,DISTRIBUTED,DOUBLE,DROP,DUMMY,DUMP,ELSE,END,ERRLVL,ESCAPE,EXCEPT,EXEC,EXECUTE,EXISTS,EXIT,FETCH,FILE,FILLFACTOR,FOR,FOREIGN,FREETEXT,FREETEXTTABLE,FROM,FULL,FUNCTION,GOTO,GRANT,GROUP,HAVING,HOLDLOCK,IDENTITY,IDENTITY_INSERT,IDENTITYCOL,IF,IN,INDEX,INNER,INSERT,INTERSECT,INTO,IS,JOIN,KEY,KILL,LEFT,LIKE,LINENO,LOAD,NATIONAL,NOCHECK,NONCLUSTERED,NOT,NULL,NULLIF,OF,OFF,OFFSETS,ON,OPEN,OPENDATASOURCE,OPENQUERY,OPENROWSET,OPENXML,OPTION,OR,ORDER,OUTER,OVER,PERCENT,PLAN,PRECISION,PRIMARY,PRINT,PROC,PROCEDURE,PUBLIC,RAISERROR,READ,READTEXT,RECONFIGURE,REFERENCES,REPLICATION,RESTORE,RESTRICT,RETURN,"
                    + "REVOKE,RIGHT,ROLLBACK,ROWCOUNT,ROWGUIDCOL,RULE,SAVE,SCHEMA,SELECT,SESSION_USER,SET,SETUSER,SHUTDOWN,SOME,STATISTICS,SYSTEM_USER,TABLE,TEXTSIZE,THEN,TO,TOP,TRAN,TRANSACTION,TRIGGER,TRUNCATE,TSEQUAL,UNION,UNIQUE,UPDATE,UPDATETEXT,USE,USER,VALUES,VARYING,VIEW,WAITFOR,WHEN,WHERE,WHILE,WITH,WRITETEXT";

    private static final java.util.Set<String> SQLSERVER_KEYWORD_SET = new java.util.HashSet<String>(
            java.util.Arrays.asList(SQLSERVER_KEYWORDS.split(",")));

    public static void dealColumnConf(Configuration originalConfig) {
        String jdbcUrl = originalConfig.getString(String.format("%s[0].%s",
                Constant.CONN_MARK, Key.JDBC_URL));

        // 探列用 connection[0] 的物化账号（外层形态下即外层账号）
        String username = originalConfig.getString(String.format("%s[0].%s",
                Constant.CONN_MARK, Key.USERNAME));
        String password = originalConfig.getString(String.format("%s[0].%s",
                Constant.CONN_MARK, Key.PASSWORD));
        String oneTable = originalConfig.getString(String.format(
                "%s[0].%s[0]", Constant.CONN_MARK, Key.TABLE));

        JdbcConnectionFactory jdbcConnectionFactory = new JdbcConnectionFactory(DATABASE_TYPE, jdbcUrl, username, password);
        dealColumnConf(originalConfig, jdbcConnectionFactory, oneTable);
    }

    public static void dealWriteMode(Configuration originalConfig, DataBaseType dataBaseType) {
        List<String> columns = originalConfig.getList(Key.COLUMN, String.class);

        String jdbcUrl = originalConfig.getString(String.format("%s[0].%s",
                Constant.CONN_MARK, Key.JDBC_URL, String.class));

        // 默认为：insert 方式
        String writeMode = originalConfig.getString(Key.WRITE_MODE, "INSERT");

        List<String> valueHolders = new ArrayList<String>(columns.size());
        for (int i = 0; i < columns.size(); i++) {
            valueHolders.add("?");
        }

        boolean forceUseUpdate = false;
        //ob10的处理
        if (dataBaseType == DataBaseType.MySql && isOB10(jdbcUrl)) {
            forceUseUpdate = true;
        }

        String writeDataSqlTemplate = WriterUtil.getWriteTemplate(columns, valueHolders, writeMode,dataBaseType, forceUseUpdate);

        LOG.info("Write data [\n{}\n], which jdbcUrl like:[{}]", writeDataSqlTemplate, jdbcUrl);

        originalConfig.set(Constant.INSERT_OR_REPLACE_TEMPLATE_MARK, writeDataSqlTemplate);
    }

    public static boolean isOB10(String jdbcUrl) {
        //ob10的处理
        if (jdbcUrl.startsWith(com.alibaba.datax.plugin.rdbms.writer.Constant.OB10_SPLIT_STRING)) {
            String[] ss = jdbcUrl.split(com.alibaba.datax.plugin.rdbms.writer.Constant.OB10_SPLIT_STRING_PATTERN);
            if (ss.length != 3) {
                throw DataXException
                        .asDataXException(
                                DBUtilErrorCode.JDBC_OB10_ADDRESS_ERROR, "JDBC OB10格式错误，请联系askdatax");
            }
            return true;
        }
        return false;
    }

}
