package com.alibaba.datax.plugin.writer.postgresqlwriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.writer.Key;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * PostgresqlWriter 的 upsert(writeMode=upsert)辅助逻辑：
 * 配置校验、INSERT ... ON CONFLICT 语句模板生成、服务端版本判定、列类型占位符。
 * 这里只包含不依赖数据库连接的纯逻辑，便于单元测试。
 */
public final class PostgresqlWriterUtil {

    private static final Logger LOG = LoggerFactory.getLogger(PostgresqlWriterUtil.class);

    /**
     * 版本号前两段数字，例如 "9.6.24"、"14.5"、"10.23 (Debian ...)"。
     * PostgreSQL 10 起版本号只有两段，9.x 及以前为三段。
     */
    private static final Pattern VERSION_PATTERN = Pattern.compile("^\\s*(\\d+)(?:\\.(\\d+))?");

    private PostgresqlWriterUtil() {
    }

    /**
     * 按目标表列类型生成占位符。PostgreSQL 不允许把 varchar 参数隐式赋给
     * 数值/布尔等列，因此统一使用 ?::type 显式转型（serial/bigserial/smallserial/bit/char 特殊处理）。
     */
    public static String valueHolder(String columnType) {
        if ("serial".equalsIgnoreCase(columnType)) {
            return "?::int";
        } else if ("bigserial".equalsIgnoreCase(columnType)) {
            return "?::int8";
        } else if ("smallserial".equalsIgnoreCase(columnType)) {
            // pgjdbc 对自增 int2 列返回伪类型名 smallserial，映射到底层真实类型 int2
            return "?::int2";
        } else if ("bit".equalsIgnoreCase(columnType)) {
            return "?::bit varying";
        } else if ("char".equalsIgnoreCase(columnType)
                || "character".equalsIgnoreCase(columnType)
                || "bpchar".equalsIgnoreCase(columnType)) {
            // JDBC 元数据里的类型名不带长度：PostgreSQL 中 ?::char 等价于 character(1)，
            // 会把 '01' 静默截成 '0'（#1928）。统一转成不带长度的 varchar（不截断），
            // 长度校验与定长补齐交给目标列自身的赋值语义，与不带 cast 的 INSERT 一致。
            return "?::varchar";
        } else if ("geography".equalsIgnoreCase(columnType)) {
            // 使用 ST_GeomFromEWKT 绑定 EWKT 文本，以保留 SRID
            return "ST_GeomFromEWKT(?)";
        }
        return "?::" + quoteTypeName(columnType);
    }

    /**
     * 引用类型名中的标识符，避免 PostgreSQL 把未加引号的混合大小写类型名折叠成小写。
     * pgjdbc 对简单类型返回原始 typname（如 {@code UserStatus}），此时需要写成
     * {@code "UserStatus"}；对非 public schema 限定类型则已经返回带引号形式
     * （如 {@code "app"."UserStatus"}），不能再重复包一层引号。
     */
    private static String quoteTypeName(String columnType) {
        if (StringUtils.isEmpty(columnType)) {
            return columnType;
        }
        StringBuilder quoted = new StringBuilder(columnType.length() + 4);
        int segmentStart = 0;
        boolean inQuotes = false;
        for (int i = 0; i < columnType.length(); i++) {
            char ch = columnType.charAt(i);
            if (ch == '"') {
                if (inQuotes && i + 1 < columnType.length() && columnType.charAt(i + 1) == '"') {
                    // 已加引号标识符内的转义双引号，跳过第二个引号
                    i++;
                } else {
                    inQuotes = !inQuotes;
                }
            } else if (ch == '.' && !inQuotes) {
                appendTypeNameSegment(quoted, columnType.substring(segmentStart, i));
                quoted.append('.');
                segmentStart = i + 1;
            }
        }
        appendTypeNameSegment(quoted, columnType.substring(segmentStart));
        return quoted.toString();
    }

    private static void appendTypeNameSegment(StringBuilder target, String segment) {
        if (segment.isEmpty()) {
            return;
        }
        if (isQuotedIdentifier(segment) || isSimpleLowerIdentifier(segment)) {
            target.append(segment);
            return;
        }
        target.append('"').append(segment.replace("\"", "\"\"")).append('"');
    }

    private static boolean isQuotedIdentifier(String segment) {
        return segment.length() >= 2
                && segment.charAt(0) == '"'
                && segment.charAt(segment.length() - 1) == '"';
    }

    private static boolean isSimpleLowerIdentifier(String segment) {
        char first = segment.charAt(0);
        if (!isLowerAsciiLetter(first) && first != '_') {
            return false;
        }
        for (int i = 1; i < segment.length(); i++) {
            char ch = segment.charAt(i);
            if (!isLowerAsciiLetter(ch) && !(ch >= '0' && ch <= '9') && ch != '_' && ch != '$') {
                return false;
            }
        }
        return true;
    }

    private static boolean isLowerAsciiLetter(char ch) {
        return ch >= 'a' && ch <= 'z';
    }

    /**
     * 校验 writeMode=upsert 的配套配置：
     * uniqueIndexColumn 必填且必须是 column 的子集；updateColumns 可选且必须是 column 的子集；
     * conflictMode 可选，仅支持 replace(默认，DO UPDATE) 与 ignore(DO NOTHING)。
     */
    public static void validateUpsertConf(Configuration config) {
        List<String> columns = config.getList(Key.COLUMN, String.class);
        if (columns == null || columns.isEmpty()) {
            throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                    "您的配置文件中的列配置信息有误. 因为您未配置写入数据库表的列名称(column), writeMode=upsert 需要依据 column 生成冲突更新语句. 请检查您的配置并作出修改.");
        }

        List<String> uniqueIndexColumns = config.getList(PostgresqlWriter.UNIQUE_INDEX_COLUMN, String.class);
        if (uniqueIndexColumns == null || uniqueIndexColumns.isEmpty()) {
            throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                    "写入模式(writeMode)配置为 upsert 时, 必须配置 uniqueIndexColumn 指定冲突目标列(对应目标表的主键或唯一约束列). 请检查您的配置并作出修改.");
        }
        // column 配置为 * 时尚未展开为真实列，子集约束留待预处理展开后复核
        boolean columnIsWildcard = columns.size() == 1 && "*".equals(columns.get(0));
        if (!columnIsWildcard) {
            checkColumnsInList(uniqueIndexColumns, columns, PostgresqlWriter.UNIQUE_INDEX_COLUMN);
        }
        if (hasDuplicateIgnoreCase(uniqueIndexColumns)) {
            throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                    String.format("uniqueIndexColumn 配置有误. 冲突目标列存在重复: %s. 请检查您的配置并作出修改.", uniqueIndexColumns));
        }

        List<String> updateColumns = config.getList(PostgresqlWriter.UPDATE_COLUMNS, String.class);
        if (updateColumns != null) {
            if (!columnIsWildcard) {
                checkColumnsInList(updateColumns, columns, PostgresqlWriter.UPDATE_COLUMNS);
            }
            if (hasDuplicateIgnoreCase(updateColumns)) {
                throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                        String.format("updateColumns 配置有误. 待更新列存在重复: %s. 请检查您的配置并作出修改.", updateColumns));
            }
        }

        String conflictMode = config.getString(PostgresqlWriter.CONFLICT_MODE);
        if (conflictMode != null) {
            String mode = conflictMode.trim().toLowerCase();
            if (!PostgresqlWriter.CONFLICT_MODE_REPLACE.equals(mode)
                    && !PostgresqlWriter.CONFLICT_MODE_IGNORE.equals(mode)) {
                throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                        String.format("conflictMode 配置有误: %s. 仅支持 replace(冲突时更新, 默认) 或 ignore(冲突时忽略). 请检查您的配置并作出修改.", conflictMode));
            }
        }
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

    /**
     * 生成 upsert 的 SQL 模板（%s 为目标表名占位符）：
     * <pre>
     * INSERT INTO %s (cols) VALUES(holders) ON CONFLICT (uniqueIndexColumn) DO UPDATE SET c=excluded.c,...
     * INSERT INTO %s (cols) VALUES(holders) ON CONFLICT (uniqueIndexColumn) DO NOTHING
     * </pre>
     *
     * @param columns           写入列，来自配置 column
     * @param valueHolders      与 columns 一一对应的占位符（含 ?::type 转型）
     * @param uniqueIndexColumns 冲突目标列，来自配置 uniqueIndexColumn，必填
     * @param updateColumns     冲突时更新的列，来自配置 updateColumns；
     *                          未配置时默认更新全部非冲突列
     * @param conflictMode      replace(默认, DO UPDATE) 或 ignore(DO NOTHING)
     */
    public static String buildUpsertTemplate(List<String> columns, List<String> valueHolders,
                                             List<String> uniqueIndexColumns, List<String> updateColumns,
                                             String conflictMode) {
        if (columns == null || columns.isEmpty() || valueHolders == null || valueHolders.size() != columns.size()) {
            throw DataXException.asDataXException(DBUtilErrorCode.CONF_ERROR,
                    "生成 upsert 语句失败. 写入列与占位符数量不一致. 请检查您的配置并作出修改.");
        }
        if (uniqueIndexColumns == null || uniqueIndexColumns.isEmpty()) {
            throw DataXException.asDataXException(DBUtilErrorCode.REQUIRED_VALUE,
                    "写入模式(writeMode)配置为 upsert 时, 必须配置 uniqueIndexColumn 指定冲突目标列. 请检查您的配置并作出修改.");
        }

        String mode = conflictMode == null ? PostgresqlWriter.CONFLICT_MODE_REPLACE : conflictMode.trim().toLowerCase();
        if (!PostgresqlWriter.CONFLICT_MODE_REPLACE.equals(mode) && !PostgresqlWriter.CONFLICT_MODE_IGNORE.equals(mode)) {
            throw DataXException.asDataXException(DBUtilErrorCode.ILLEGAL_VALUE,
                    String.format("conflictMode 配置有误: %s. 仅支持 replace(冲突时更新, 默认) 或 ignore(冲突时忽略). 请检查您的配置并作出修改.", conflictMode));
        }

        String insertPart = new StringBuilder().append("INSERT INTO %s (")
                .append(StringUtils.join(columns, ","))
                .append(") VALUES(").append(StringUtils.join(valueHolders, ","))
                .append(")").toString();
        String conflictPart = " ON CONFLICT (" + StringUtils.join(uniqueIndexColumns, ",") + ")";

        if (PostgresqlWriter.CONFLICT_MODE_IGNORE.equals(mode)) {
            return insertPart + conflictPart + " DO NOTHING";
        }

        List<String> toUpdate = new ArrayList<String>();
        if (updateColumns != null && !updateColumns.isEmpty()) {
            toUpdate.addAll(updateColumns);
        } else {
            // 缺省更新全部非冲突列：冲突列本身无需更新
            for (String column : columns) {
                if (!containsIgnoreCase(uniqueIndexColumns, column)) {
                    toUpdate.add(column);
                }
            }
        }
        if (toUpdate.isEmpty()) {
            // 写入列全部是冲突列时没有可更新的列，DO UPDATE SET 为空是非法语法，等价退化为 DO NOTHING
            LOG.warn("upsert 写入列全部为冲突目标列, 没有可更新的列, 冲突时按 DO NOTHING 处理. column: {}, uniqueIndexColumn: {}",
                    columns, uniqueIndexColumns);
            return insertPart + conflictPart + " DO NOTHING";
        }

        StringBuilder sb = new StringBuilder(insertPart).append(conflictPart).append(" DO UPDATE SET ");
        boolean first = true;
        for (String column : toUpdate) {
            if (!first) {
                sb.append(",");
            } else {
                first = false;
            }
            sb.append(column).append("=excluded.").append(column);
        }
        return sb.toString();
    }

    /**
     * 判断 PostgreSQL 服务端版本是否支持 INSERT ... ON CONFLICT（9.5 引入）。
     * 版本号为空或无法解析时按支持处理（部分兼容 PostgreSQL 协议的数据库版本号不形如 PostgreSQL），
     * 由服务端自行校验语法；能明确解析且低于 9.5 时返回 false。
     */
    public static boolean supportUpsert(String databaseProductVersion) {
        if (StringUtils.isBlank(databaseProductVersion)) {
            return true;
        }
        Matcher matcher = VERSION_PATTERN.matcher(databaseProductVersion);
        if (!matcher.find()) {
            return true;
        }
        try {
            int major = Integer.parseInt(matcher.group(1));
            if (major >= 10) {
                return true;
            }
            if (major == 9) {
                int minor = matcher.group(2) == null ? 0 : Integer.parseInt(matcher.group(2));
                return minor >= 5;
            }
            return false;
        } catch (NumberFormatException e) {
            // 版本号异常大等无法解析的情况，按支持处理
            return true;
        }
    }
}
