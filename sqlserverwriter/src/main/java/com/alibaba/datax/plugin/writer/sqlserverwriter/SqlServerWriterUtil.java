package com.alibaba.datax.plugin.writer.sqlserverwriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.writer.Key;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * SqlServerWriter 的 upsert(writeMode=upsert)辅助逻辑：
 * 仅包含配置校验与 MERGE INTO 语句模板生成，不依赖数据库连接。
 * SQL Server 没有 MySQL 的 INSERT ... ON DUPLICATE KEY UPDATE / REPLACE 语义，
 * 冲突处理使用原生 MERGE INTO（2008 起支持），配 conflictMode=replace/ignore。
 * 配置键：uniqueIndexColumn(单组)/uniqueIndexColumns(多组)、updateColumn、conflictMode(必填)。
 */
public final class SqlServerWriterUtil {

    private static final Logger LOG = LoggerFactory.getLogger(SqlServerWriterUtil.class);

    /**
     * T-SQL 保留关键字（Microsoft 官方保留字列表，另含 NULL）。
     * 命中关键字或含空白的列名在目标表侧自动加 [ ] 转义。
     */
    private static final String SQLSERVER_KEYWORDS =
            "ADD,ALL,ALTER,AND,INVOKE,ANY,AS,ASC,AUTHORIZATION,BACKUP,BEGIN,BETWEEN,BREAK,BROWSE,BULK,BY,CASCADE,CASE,CHECK,CHECKPOINT,CLOSE,CLUSTERED,COALESCE,COLLATE,COLUMN,COMMIT,COMPUTE,CONSTRAINT,CONTAINS,CONTAINSTABLE,CONTINUE,CONVERT,CREATE,CROSS,CURRENT,CURRENT_DATE,CURRENT_TIME,CURRENT_TIMESTAMP,CURRENT_USER,CURSOR,DATABASE,DBCC,DEALLOCATE,DECLARE,DEFAULT,DELETE,DENY,DESC,DISK,DISTINCT,DISTRIBUTED,DOUBLE,DROP,DUMMY,DUMP,ELSE,END,ERRLVL,ESCAPE,EXCEPT,EXEC,EXECUTE,EXISTS,EXIT,FETCH,FILE,FILLFACTOR,FOR,FOREIGN,FREETEXT,FREETEXTTABLE,FROM,FULL,FUNCTION,GOTO,GRANT,GROUP,HAVING,HOLDLOCK,IDENTITY,IDENTITY_INSERT,IDENTITYCOL,IF,IN,INDEX,INNER,INSERT,INTERSECT,INTO,IS,JOIN,KEY,KILL,LEFT,LIKE,LINENO,LOAD,NATIONAL,NOCHECK,NONCLUSTERED,NOT,NULL,NULLIF,OF,OFF,OFFSETS,ON,OPEN,OPENDATASOURCE,OPENQUERY,OPENROWSET,OPENXML,OPTION,OR,ORDER,OUTER,OVER,PERCENT,PLAN,PRECISION,PRIMARY,PRINT,PROC,PROCEDURE,PUBLIC,RAISERROR,READ,READTEXT,RECONFIGURE,REFERENCES,REPLICATION,RESTORE,RESTRICT,RETURN,"
                    + "REVOKE,RIGHT,ROLLBACK,ROWCOUNT,ROWGUIDCOL,RULE,SAVE,SCHEMA,SELECT,SESSION_USER,SET,SETUSER,SHUTDOWN,SOME,STATISTICS,SYSTEM_USER,TABLE,TEXTSIZE,THEN,TO,TOP,TRAN,TRANSACTION,TRIGGER,TRUNCATE,TSEQUAL,UNION,UNIQUE,UPDATE,UPDATETEXT,USE,USER,VALUES,VARYING,VIEW,WAITFOR,WHEN,WHERE,WHILE,WITH,WRITETEXT";

    private static final Set<String> KEYWORDS = new HashSet<String>(Arrays.asList(SQLSERVER_KEYWORDS.split(",")));

    private SqlServerWriterUtil() {
    }

    /**
     * 校验 writeMode=upsert 的配套配置：
     * uniqueIndexColumn(一维) 或 uniqueIndexColumns(二维，多组唯一键) 二选一必填，
     * 所有列必须是 column 的子集；updateColumn 可选且必须是 column 的子集；
     * conflictMode 必填，仅支持 replace(冲突时更新) 与 ignore(冲突时忽略)。
     */
    public static void validateUpsertConf(Configuration config) {
        List<String> columns = config.getList(Key.COLUMN, String.class);
        if (columns == null || columns.isEmpty()) {
            throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                    "您的配置文件中的列配置信息有误. 因为您未配置写入数据库表的列名称(column), writeMode=upsert 需要依据 column 生成 MERGE 语句. 请检查您的配置并作出修改.");
        }

        // column 配置为 * 时尚未展开为真实列，子集约束留待预处理展开后复核
        boolean columnIsWildcard = columns.size() == 1 && "*".equals(columns.get(0));

        List<List<String>> groups = parseUniqueIndexGroups(config);
        for (List<String> group : groups) {
            if (!columnIsWildcard) {
                checkColumnsInList(group, columns, Key.UNIQUE_INDEX_COLUMNS);
            }
            if (hasDuplicateIgnoreCase(group)) {
                throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                        String.format("uniqueIndexColumn(s) 配置有误. 匹配列存在重复: %s. 请检查您的配置并作出修改.", group));
            }
        }

        List<String> updateColumns = config.getList(Key.UPDATE_COLUMN, String.class);
        if (updateColumns != null) {
            if (!columnIsWildcard) {
                checkColumnsInList(updateColumns, columns, Key.UPDATE_COLUMN);
            }
            if (hasDuplicateIgnoreCase(updateColumns)) {
                throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                        String.format("updateColumn 配置有误. 待更新列存在重复: %s. 请检查您的配置并作出修改.", updateColumns));
            }
        }

        String conflictMode = config.getString(SqlServerWriter.CONFLICT_MODE);
        if (conflictMode == null || conflictMode.trim().isEmpty()) {
            throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                    "写入模式(writeMode)配置为 upsert 时, 必须配置 conflictMode 指定冲突处理策略: replace(冲突时更新) 或 ignore(冲突时忽略). 请检查您的配置并作出修改.");
        }
        String mode = conflictMode.trim().toLowerCase();
        if (!SqlServerWriter.CONFLICT_MODE_REPLACE.equals(mode)
                && !SqlServerWriter.CONFLICT_MODE_IGNORE.equals(mode)) {
            throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                    String.format("conflictMode 配置有误: %s. 仅支持 replace(冲突时更新) 或 ignore(冲突时忽略). 请检查您的配置并作出修改.", conflictMode));
        }
    }

    /**
     * 解析冲突匹配列分组：uniqueIndexColumn(一维) 与 uniqueIndexColumns(二维) 二选一。
     * 一维视为单组；二维每个元素是一组唯一索引列，组间在 ON 子句中用 OR 连接。
     */
    public static List<List<String>> parseUniqueIndexGroups(Configuration config) {
        List<Object> flat = config.getList(Key.UNIQUE_INDEX_COLUMN);
        List<Object> nested = config.getList(Key.UNIQUE_INDEX_COLUMNS);
        if (flat != null && !flat.isEmpty() && nested != null && !nested.isEmpty()) {
            throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                    "uniqueIndexColumn 与 uniqueIndexColumns 只能配置一个. 单组唯一键用 uniqueIndexColumn:[\"col\",...], 多组唯一键用 uniqueIndexColumns:[[\"col\",...],[...]]. 请检查您的配置并作出修改.");
        }

        List<Object> raw = (flat != null && !flat.isEmpty()) ? flat : nested;
        if (raw == null || raw.isEmpty()) {
            throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                    "写入模式(writeMode)配置为 upsert 时, 必须配置 uniqueIndexColumn(单组) 或 uniqueIndexColumns(多组) 指定 MERGE 的匹配列(对应目标表的主键或唯一约束列). 请检查您的配置并作出修改.");
        }

        List<List<String>> groups = new ArrayList<List<String>>();
        boolean allString = true;
        for (Object each : raw) {
            if (!(each instanceof String)) {
                allString = false;
                break;
            }
        }
        if (allString) {
            // 一维形态：单组
            List<String> group = new ArrayList<String>();
            for (Object each : raw) {
                group.add((String) each);
            }
            groups.add(group);
        } else {
            for (Object each : raw) {
                if (!(each instanceof List)) {
                    throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                            String.format("uniqueIndexColumn(s) 配置有误: 元素 [%s] 既不是列名也不是一组列. 单组用 [\"col\",...], 多组用 [[\"col\",...],[...]]. 请检查您的配置并作出修改.", each));
                }
                List<String> group = new ArrayList<String>();
                for (Object col : (List<?>) each) {
                    if (!(col instanceof String)) {
                        throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                                String.format("uniqueIndexColumns 配置有误: 组内元素 [%s] 不是列名字符串. 请检查您的配置并作出修改.", col));
                    }
                    group.add((String) col);
                }
                if (group.isEmpty()) {
                    throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                            "uniqueIndexColumns 配置有误: 存在空的匹配列分组. 请检查您的配置并作出修改.");
                }
                groups.add(group);
            }
        }
        return groups;
    }

    /**
     * 生成 upsert 的 MERGE INTO SQL 模板（%s 为目标表名占位符）：
     * <pre>
     * MERGE INTO %s WITH (HOLDLOCK) t
     * USING (SELECT ? AS v1, ? AS v2) s
     * ON (t.id = s.v1)
     * WHEN MATCHED THEN UPDATE SET t.name = s.v2
     * WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.v1, s.v2);
     * </pre>
     * - 源列使用 v1/v2 位置别名而不是真实列名，避免列名与关键字冲突；每个占位符只出现一次，
     *   绑定顺序与 column 一致，沿用公共的批量绑定路径。
     * - 多组唯一键时 ON 子句为 (组1) OR (组2)。
     * - 目标表侧列名命中 T-SQL 关键字或含空白时自动加 [ ] 转义。
     * - USING (SELECT ...) 不需要 FROM（SQL Server 无 dual）。
     * - WITH (HOLDLOCK)：MERGE 在并发写入下不加该提示可能出现主键冲突竞态，官方建议对目标表加 HOLDLOCK。
     * - 结尾分号必须有：T-SQL 要求 MERGE 语句以分号结束。
     *
     * @param columns       写入列，来自配置 column
     * @param valueHolders  与 columns 一一对应的占位符
     * @param uniqueGroups  匹配列分组，来自配置 uniqueIndexColumn/uniqueIndexColumns，必填；
     *                      组内 AND，组间 OR
     * @param updateColumns 冲突时更新的列，来自配置 updateColumn；
     *                      未配置时默认更新全部非匹配列。匹配列会被自动剔除
     * @param conflictMode  replace(冲突时更新) 或 ignore(冲突时忽略)，必填
     */
    public static String buildUpsertTemplate(List<String> columns, List<String> valueHolders,
                                             List<List<String>> uniqueGroups, List<String> updateColumns,
                                             String conflictMode) {
        if (columns == null || columns.isEmpty() || valueHolders == null || valueHolders.size() != columns.size()) {
            throw DataXException.asDataXException(DBUtilErrorCode.CONF_ERROR,
                    "生成 upsert 语句失败. 写入列与占位符数量不一致. 请检查您的配置并作出修改.");
        }
        if (uniqueGroups == null || uniqueGroups.isEmpty()) {
            throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                    "写入模式(writeMode)配置为 upsert 时, 必须配置 uniqueIndexColumn(s) 指定匹配列. 请检查您的配置并作出修改.");
        }
        if (conflictMode == null || conflictMode.trim().isEmpty()) {
            throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                    "写入模式(writeMode)配置为 upsert 时, 必须配置 conflictMode 指定冲突处理策略: replace 或 ignore. 请检查您的配置并作出修改.");
        }
        String mode = conflictMode.trim().toLowerCase();
        if (!SqlServerWriter.CONFLICT_MODE_REPLACE.equals(mode) && !SqlServerWriter.CONFLICT_MODE_IGNORE.equals(mode)) {
            throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                    String.format("conflictMode 配置有误: %s. 仅支持 replace(冲突时更新) 或 ignore(冲突时忽略). 请检查您的配置并作出修改.", conflictMode));
        }

        // 全部匹配列（跨组并集）：缺省更新列与显式更新列都要剔除它们
        List<String> allUniqueColumns = new ArrayList<String>();
        for (List<String> group : uniqueGroups) {
            for (String column : group) {
                if (!containsIgnoreCase(allUniqueColumns, column)) {
                    allUniqueColumns.add(column);
                }
            }
        }

        StringBuilder sourceSelect = new StringBuilder("SELECT ");
        boolean first = true;
        for (int i = 0; i < valueHolders.size(); i++) {
            if (!first) {
                sourceSelect.append(", ");
            } else {
                first = false;
            }
            sourceSelect.append(valueHolders.get(i)).append(" AS v").append(i + 1);
        }

        StringBuilder onClause = new StringBuilder();
        boolean firstGroup = true;
        for (List<String> group : uniqueGroups) {
            if (uniqueGroups.size() > 1) {
                if (!firstGroup) {
                    onClause.append(" OR ");
                }
                onClause.append("(");
            }
            first = true;
            for (String onColumn : group) {
                if (!first) {
                    onClause.append(" AND ");
                } else {
                    first = false;
                }
                String sourceAlias = sourceAlias(columns, onColumn);
                onClause.append("t.").append(translateColumnName(onColumn)).append(" = s.").append(sourceAlias);
            }
            if (uniqueGroups.size() > 1) {
                onClause.append(")");
            }
            firstGroup = false;
        }

        StringBuilder sb = new StringBuilder();
        sb.append("MERGE INTO %s WITH (HOLDLOCK) t\n");
        sb.append("USING (").append(sourceSelect).append(") s\n");
        sb.append("ON (").append(onClause).append(")\n");

        if (SqlServerWriter.CONFLICT_MODE_REPLACE.equals(mode)) {
            sb.append("WHEN MATCHED THEN UPDATE SET ");
            // SET 目标列剔除全部匹配列（命中时值相等，更新无意义）
            List<String> toUpdate = new ArrayList<String>();
            if (updateColumns != null && !updateColumns.isEmpty()) {
                for (String column : updateColumns) {
                    if (containsIgnoreCase(allUniqueColumns, column)) {
                        LOG.warn("updateColumn 中的列 [{}] 同时是 uniqueIndexColumn(s) 匹配列, 已自动跳过.", column);
                    } else {
                        toUpdate.add(column);
                    }
                }
            } else {
                for (String column : columns) {
                    if (!containsIgnoreCase(allUniqueColumns, column)) {
                        toUpdate.add(column);
                    }
                }
            }

            // 引用列只剔除“本次 ON 实际命中组”的匹配列：T-SQL 禁止更新 ON 子句引用的列（错误 5406），
            // 多组唯一键时任一组都可能命中，用 CASE 按命中组选择表达式，命中组的列保持原值
            List<String> setColumns = new ArrayList<String>();
            for (String column : columns) {
                if (!containsIgnoreCase(toUpdate, column) || containsIgnoreCase(allUniqueColumns, column)) {
                    continue;
                }
                if (!setColumns.isEmpty()) {
                    sb.append(", ");
                }
                String target = "t." + translateColumnName(column);
                String source = "s." + sourceAlias(columns, column);
                List<List<String>> referencing = new ArrayList<List<String>>();
                for (List<String> group : uniqueGroups) {
                    if (containsIgnoreCase(group, column)) {
                        referencing.add(group);
                    }
                }
                if (referencing.isEmpty()) {
                    sb.append(target).append(" = ").append(source);
                } else {
                    sb.append(target).append(" = CASE");
                    for (List<String> group : referencing) {
                        sb.append(" WHEN ").append(groupMatchPredicate(group, columns)).append(" THEN ").append(target);
                    }
                    sb.append(" ELSE ").append(source).append(" END");
                }
                setColumns.add(column);
            }

            if (!setColumns.isEmpty()) {
                sb.append("\n");
            } else {
                // 没有可更新的列时省略 WHEN MATCHED 子句：命中即保持原值（等价 ignore）
                LOG.warn("upsert 没有可更新的列(写入列全部为匹配列或 updateColumn 全为匹配列), 命中已有行时保持原值. column: {}, uniqueIndexColumn(s): {}",
                        columns, uniqueGroups);
                // 删掉刚写入的 WHEN MATCHED 头
                String head = "WHEN MATCHED THEN UPDATE SET ";
                sb.setLength(sb.length() - head.length());
            }
        }

        sb.append("WHEN NOT MATCHED THEN INSERT (");
        first = true;
        for (String column : columns) {
            if (!first) {
                sb.append(", ");
            } else {
                first = false;
            }
            sb.append(translateColumnName(column));
        }
        sb.append(") VALUES (");
        first = true;
        for (int i = 0; i < columns.size(); i++) {
            if (!first) {
                sb.append(", ");
            } else {
                first = false;
            }
            sb.append("s.v").append(i + 1);
        }
        sb.append(");");

        return sb.toString();
    }

    /**
     * 某一组唯一键的命中判定式：t.k1 = s.v1 AND t.k2 = s.v2 ...
     * 用于多组唯一键时 UPDATE SET 的 CASE 分支：命中组的匹配列保持原值，避免 T-SQL 错误 5406。
     */
    private static String groupMatchPredicate(List<String> group, List<String> columns) {
        StringBuilder predicate = new StringBuilder();
        boolean first = true;
        for (String column : group) {
            if (!first) {
                predicate.append(" AND ");
            } else {
                first = false;
            }
            predicate.append("t.").append(translateColumnName(column))
                    .append(" = s.").append(sourceAlias(columns, column));
        }
        return predicate.toString();
    }

    /**
     * 目标表侧列名转义：命中 T-SQL 关键字或含空白（空格/制表符/换行）时加 [ ]；
     * 已经带 [ ] 的列名原样保留。
     */
    public static String translateColumnName(String columnName) {
        if (columnName == null) {
            return null;
        }
        if (columnName.startsWith("[") && columnName.endsWith("]")) {
            return columnName;
        }
        boolean hasWhitespace = columnName.indexOf(' ') >= 0
                || columnName.indexOf('\t') >= 0 || columnName.indexOf('\n') >= 0;
        if (KEYWORDS.contains(columnName.toUpperCase()) || hasWhitespace) {
            return "[" + columnName + "]";
        }
        return columnName;
    }

    private static String sourceAlias(List<String> columns, String column) {
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i) != null && columns.get(i).equalsIgnoreCase(stripBrackets(column))) {
                return "v" + (i + 1);
            }
        }
        throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                String.format("列 [%s] 不在 column 配置的列 %s 中. 请检查您的配置并作出修改.", column, columns));
    }

    private static String stripBrackets(String column) {
        if (column != null && column.startsWith("[") && column.endsWith("]") && column.length() > 2) {
            return column.substring(1, column.length() - 1);
        }
        return column;
    }

    private static void checkColumnsInList(List<String> toCheck, List<String> columns, String keyName) {
        for (String column : toCheck) {
            if (StringUtils.isBlank(column)) {
                throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                        String.format("%s 配置有误. 列名不能为空. 请检查您的配置并作出修改.", keyName));
            }
            if (!containsIgnoreCase(columns, column)) {
                throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                        String.format("%s 配置有误. 列 [%s] 不在 column 配置的列 %s 中. 请检查您的配置并作出修改.", keyName, column, columns));
            }
        }
    }

    private static boolean containsIgnoreCase(List<String> columns, String column) {
        String stripped = stripBrackets(column);
        for (String c : columns) {
            if (c != null && stripBrackets(c).equalsIgnoreCase(stripped)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasDuplicateIgnoreCase(List<String> columns) {
        for (int i = 0; i < columns.size(); i++) {
            for (int j = i + 1; j < columns.size(); j++) {
                if (columns.get(i) != null && stripBrackets(columns.get(i)).equalsIgnoreCase(stripBrackets(columns.get(j)))) {
                    return true;
                }
            }
        }
        return false;
    }
}