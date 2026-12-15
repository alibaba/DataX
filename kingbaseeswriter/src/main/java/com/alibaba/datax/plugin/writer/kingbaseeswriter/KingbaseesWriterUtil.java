package com.alibaba.datax.plugin.writer.kingbaseeswriter;

import org.apache.commons.lang3.StringUtils;

/**
 * KingbaseesWriter 的列类型占位符纯逻辑（不依赖数据库连接，便于单元测试）。
 *
 * <p>与 PostgresqlWriterUtil.valueHolder 同口径（KingbaseES 为 PG 系内核，
 * JDBC 元数据行为一致，均已实测）：
 * <ul>
 *   <li>serial/bigserial/smallserial 伪类型名映射到底层真实类型（#1733 补齐 smallserial）；</li>
 *   <li>char 族（char/character/bpchar）转 varchar，避免 ?::char 等价 character(1)
 *       把 '0123' 静默截成 '0'（#1928，V8R6/V9 × oracle/pg 均复现）；</li>
 *   <li>混合大小写类型名（如枚举 "UserStatus"）加引号，避免未加引号被折叠成小写
 *       （#1733：pg 兼容模式报 type "userstatus" does not exist；oracle 兼容模式
 *       大小写不敏感会掩盖该问题，加引号在两种模式下均安全）。</li>
 * </ul>
 */
public final class KingbaseesWriterUtil {

    private KingbaseesWriterUtil() {
    }

    /**
     * 按目标表列类型生成占位符。KingbaseES 不允许把 varchar 参数隐式赋给
     * 数值/布尔等列，因此统一使用 ?::type 显式转型（serial 族/bit/char 族特殊处理）。
     */
    public static String valueHolder(String columnType) {
        if ("serial".equalsIgnoreCase(columnType)) {
            return "?::int";
        } else if ("bigserial".equalsIgnoreCase(columnType)) {
            // KingbaseES 元数据对 BIGSERIAL 列返回类型名 bigserial（而非 int8），
            // ?::bigserial 报 type "bigserial" does not exist（V8R6/V9 × oracle/pg 均实测）
            return "?::int8";
        } else if ("smallserial".equalsIgnoreCase(columnType)) {
            // 同 bigserial：元数据返回伪类型名 smallserial，映射到底层真实类型 int2
            return "?::int2";
        } else if ("bit".equalsIgnoreCase(columnType)) {
            return "?::bit varying";
        } else if ("char".equalsIgnoreCase(columnType)
                || "character".equalsIgnoreCase(columnType)
                || "bpchar".equalsIgnoreCase(columnType)) {
            // JDBC 元数据里的类型名不带长度：?::char 等价 character(1)，
            // 会把 '0123' 静默截成 '0'（#1928 同源问题，两种兼容模式均实测复现）。
            // 统一转成不带长度的 varchar（不截断），长度校验与定长补齐交给目标列
            // 自身的赋值语义，与不带 cast 的 INSERT 一致。
            return "?::varchar";
        }
        return "?::" + quoteTypeName(columnType);
    }

    /**
     * 引用类型名中的标识符，避免 KingbaseES 把未加引号的混合大小写类型名折叠成小写。
     * 驱动对简单类型返回原始 typname（如 {@code UserStatus}），此时需要写成
     * {@code "UserStatus"}；对非 public schema 限定类型则已经返回带引号形式
     * （如 {@code "app"."UserStatus"}），不能再重复包一层引号。
     * 逻辑与 PostgresqlWriterUtil.quoteTypeName 一致（#1733 / PR #2535）。
     */
    static String quoteTypeName(String columnType) {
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
}
