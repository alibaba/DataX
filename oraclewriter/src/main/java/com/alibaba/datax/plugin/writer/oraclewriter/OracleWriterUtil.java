package com.alibaba.datax.plugin.writer.oraclewriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.writer.Key;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * OracleWriter 的 merge(writeMode=merge)辅助逻辑：
 * 仅包含配置校验与 MERGE INTO 语句模板生成，不依赖数据库连接。
 * Oracle 没有 MySQL 的 INSERT ... ON DUPLICATE KEY UPDATE / REPLACE 语义，
 * 冲突更新使用原生 MERGE INTO。
 * 配置键：uniqueIndexColumn（匹配列）/ updateColumn（冲突更新列）。
 */
public final class OracleWriterUtil {

    private static final Logger LOG = LoggerFactory.getLogger(OracleWriterUtil.class);

    private OracleWriterUtil() {
    }

    /**
     * 校验 writeMode=merge 的配套配置：
     * uniqueIndexColumn 必填且必须是 column 的子集；updateColumn 可选且必须是 column 的子集。
     */
    public static void validateMergeConf(Configuration config) {
        List<String> columns = config.getList(Key.COLUMN, String.class);
        if (columns == null || columns.isEmpty()) {
            throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                    "您的配置文件中的列配置信息有误. 因为您未配置写入数据库表的列名称(column), writeMode=merge 需要依据 column 生成 MERGE 语句. 请检查您的配置并作出修改.");
        }

        List<String> uniqueIndexColumns = config.getList(Key.UNIQUE_INDEX_COLUMN, String.class);
        if (uniqueIndexColumns == null || uniqueIndexColumns.isEmpty()) {
            throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                    "写入模式(writeMode)配置为 merge 时, 必须配置 uniqueIndexColumn 指定 MERGE 的匹配列(对应目标表的主键或唯一约束列). 请检查您的配置并作出修改.");
        }
        // column 配置为 * 时尚未展开为真实列，子集约束留待预处理展开后复核
        boolean columnIsWildcard = columns.size() == 1 && "*".equals(columns.get(0));
        if (!columnIsWildcard) {
            checkColumnsInList(uniqueIndexColumns, columns, Key.UNIQUE_INDEX_COLUMN);
        }
        if (hasDuplicateIgnoreCase(uniqueIndexColumns)) {
            throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                    String.format("uniqueIndexColumn 配置有误. 匹配列存在重复: %s. 请检查您的配置并作出修改.", uniqueIndexColumns));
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
    }

    /**
     * 生成 merge 的 MERGE INTO SQL 模板（%s 为目标表名占位符）：
     * <pre>
     * MERGE INTO %s t
     * USING (SELECT ? AS v1, ? AS v2 FROM dual) s
     * ON (t.id = s.v1)
     * WHEN MATCHED THEN UPDATE SET t.name = s.v2
     * WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.v1, s.v2)
     * </pre>
     * 源列使用 v1/v2 位置别名而不是真实列名，避免列名与 Oracle 关键字冲突；
     * 每个占位符只出现一次，绑定顺序与 column 一致，沿用公共的批量绑定路径。
     *
     * @param columns            写入列，来自配置 column
     * @param valueHolders       与 columns 一一对应的占位符
     * @param uniqueIndexColumns 匹配列，来自配置 uniqueIndexColumn，必填
     * @param updateColumns      冲突时更新的列，来自配置 updateColumn；
     *                           未配置时默认更新全部非匹配列。
     *                           匹配列不允许出现在 UPDATE SET 中（ORA-38104），会被自动剔除
     */
    public static String buildMergeTemplate(List<String> columns, List<String> valueHolders,
                                            List<String> uniqueIndexColumns, List<String> updateColumns) {
        if (columns == null || columns.isEmpty() || valueHolders == null || valueHolders.size() != columns.size()) {
            throw DataXException.asDataXException(DBUtilErrorCode.CONF_ERROR,
                    "生成 merge 语句失败. 写入列与占位符数量不一致. 请检查您的配置并作出修改.");
        }
        if (uniqueIndexColumns == null || uniqueIndexColumns.isEmpty()) {
            throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                    "写入模式(writeMode)配置为 merge 时, 必须配置 uniqueIndexColumn 指定匹配列. 请检查您的配置并作出修改.");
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
        first = true;
        for (String onColumn : uniqueIndexColumns) {
            if (!first) {
                onClause.append(" AND ");
            } else {
                first = false;
            }
            String sourceAlias = sourceAlias(columns, onColumn);
            onClause.append("t.").append(onColumn).append(" = s.").append(sourceAlias);
        }

        List<String> toUpdate = new ArrayList<String>();
        if (updateColumns != null && !updateColumns.isEmpty()) {
            for (String column : updateColumns) {
                // ON 子句引用的列不能更新，否则 Oracle 报 ORA-38104；显式配置了也剔除并告警
                if (containsIgnoreCase(uniqueIndexColumns, column)) {
                    LOG.warn("updateColumn 中的列 [{}] 同时是 uniqueIndexColumn 匹配列, MERGE 不允许更新 ON 子句引用的列(ORA-38104), 已自动跳过.", column);
                } else {
                    toUpdate.add(column);
                }
            }
        } else {
            // 缺省更新全部非匹配列：匹配列本身无需更新
            for (String column : columns) {
                if (!containsIgnoreCase(uniqueIndexColumns, column)) {
                    toUpdate.add(column);
                }
            }
        }

        StringBuilder sb = new StringBuilder();
        sb.append("MERGE INTO %s t\n");
        sb.append("USING (").append(sourceSelect).append(" FROM dual) s\n");
        sb.append("ON (").append(onClause).append(")\n");

        if (!toUpdate.isEmpty()) {
            sb.append("WHEN MATCHED THEN UPDATE SET ");
            first = true;
            for (String column : toUpdate) {
                if (!first) {
                    sb.append(", ");
                } else {
                    first = false;
                }
                sb.append("t.").append(column).append(" = s.").append(sourceAlias(columns, column));
            }
            sb.append("\n");
        } else {
            // 没有可更新的列时省略 WHEN MATCHED 子句：命中即保持原值（等价 insert-if-absent）
            LOG.warn("merge 没有可更新的列(写入列全部为匹配列或 updateColumn 全为匹配列), 命中已有行时保持原值. column: {}, uniqueIndexColumn: {}",
                    columns, uniqueIndexColumns);
        }

        sb.append("WHEN NOT MATCHED THEN INSERT (");
        sb.append(StringUtils.join(columns, ", "));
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
        sb.append(")");

        return sb.toString();
    }

    private static String sourceAlias(List<String> columns, String column) {
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i) != null && columns.get(i).equalsIgnoreCase(column)) {
                return "v" + (i + 1);
            }
        }
        throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                String.format("列 [%s] 不在 column 配置的列 %s 中. 请检查您的配置并作出修改.", column, columns));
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
        for (String c : columns) {
            if (c != null && c.equalsIgnoreCase(column)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasDuplicateIgnoreCase(List<String> columns) {
        for (int i = 0; i < columns.size(); i++) {
            for (int j = i + 1; j < columns.size(); j++) {
                if (columns.get(i) != null && columns.get(i).equalsIgnoreCase(columns.get(j))) {
                    return true;
                }
            }
        }
        return false;
    }
}