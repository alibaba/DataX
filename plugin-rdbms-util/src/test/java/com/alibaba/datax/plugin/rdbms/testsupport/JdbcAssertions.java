package com.alibaba.datax.plugin.rdbms.testsupport;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * JDBC 读回断言工具（随 plugin-rdbms-util 的 test-jar 发布）。
 *
 * <p>提供按行字符串比对的快捷入口，免去 Writer 集成测试收尾的
 * 「SELECT 读回 → ResultSet 遍历 → 逐列 assertEquals」样板；
 * 需要按类型精细断言（getDouble 精度、getDate 等）时仍可直接用 JDBC。</p>
 */
public final class JdbcAssertions {

    private JdbcAssertions() {
    }

    /**
     * 执行查询并把所有行按列转成字符串（NULL 保持 null），便于与期望表比对。
     */
    public static List<List<String>> queryRows(Connection connection, String sql) throws SQLException {
        List<List<String>> rows = new ArrayList<List<String>>();
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            int columnCount = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                List<String> row = new ArrayList<String>(columnCount);
                for (int i = 1; i <= columnCount; i++) {
                    row.add(rs.getString(i));
                }
                rows.add(row);
            }
        }
        return rows;
    }

    /**
     * 断言查询结果与期望行完全一致（顺序敏感，SQL 里请写 ORDER BY）。
     *
     * @param expected 每行的列字符串值；数值列注意数据库的字符串化格式（如 PG NUMERIC 的 "95.50"）
     */
    public static void assertRows(Connection connection, String sql, String[]... expected) throws SQLException {
        List<List<String>> actual = queryRows(connection, sql);
        if (actual.size() != expected.length) {
            throw new AssertionError("行数不符，期望 " + expected.length + " 实际 " + actual.size()
                    + "，实际数据: " + actual + "，SQL: " + sql);
        }
        for (int i = 0; i < expected.length; i++) {
            List<String> expectedRow = Arrays.asList(expected[i]);
            if (!expectedRow.equals(actual.get(i))) {
                throw new AssertionError("第 " + i + " 行不符，期望 " + expectedRow
                        + " 实际 " + actual.get(i) + "，SQL: " + sql);
            }
        }
    }

    /** 断言 COUNT 结果。 */
    public static void assertCount(Connection connection, String table, long expected) throws SQLException {
        long actual = queryLong(connection, "SELECT COUNT(*) FROM " + table);
        if (actual != expected) {
            throw new AssertionError(table + " 行数不符，期望 " + expected + " 实际 " + actual);
        }
    }

    /** 查询单个 long 值（无行时返回 -1）。 */
    public static long queryLong(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            return rs.next() ? rs.getLong(1) : -1L;
        }
    }

    /** 查询单个字符串值（无行时返回 null）。 */
    public static String queryString(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    /** 执行 DDL/DML（建表、灌数、清理）。 */
    public static void execute(Connection connection, String... sqls) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            for (String sql : sqls) {
                statement.execute(sql);
            }
        }
    }
}