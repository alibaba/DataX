package com.alibaba.datax.plugin.writer.duckdbwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Locale;

/**
 * DuckDB 写入扩展：复合/扩展类型按 JSON 字符串 + CAST 写入。
 *
 * <p>写路径（duckdb_jdbc 2.0.1.0 实测）：</p>
 * <ul>
 * <li>STRUCT ← 标准 JSON 对象字符串：{@code CAST(? AS STRUCT(x INTEGER, y VARCHAR))}，
 *     值 {@code {"x":1,"y":"foo"}} 可直写；</li>
 * <li>LIST ← JSON 数组字符串：{@code CAST(? AS INTEGER[])}，值 {@code [1,2]} 可直写；</li>
 * <li>JSON ← setString 直写（typeName=JSON 也统一走 CAST，行为一致）；</li>
 * <li>HUGEINT/UUID/ENUM ← CAST(? AS 类型) + 字符串，HUGEINT 全精度；</li>
 * <li>TIMESTAMPTZ ← CAST(? AS TIMESTAMP WITH TIME ZONE) + ISO 字符串；</li>
 * <li><b>MAP 不支持</b>：实测 {@code CAST('{"a":1}' AS MAP(...))} 报 Conversion Error，
 *     JSON 对象与 MAP 字面量语法不兼容；一期给出明确报错（引导 preSql/自行转换），
 *     不静默写脏数据。</li>
 * </ul>
 *
 * <p>typeName 来自目标表元数据（框架 getColumnMetaData），STRUCT 的 typeName 形如
 * {@code STRUCT(x INTEGER, y VARCHAR)}，可直接放进 CAST。</p>
 */
public class DuckdbCommonWriter {

    public static class Task extends CommonRdbmsWriter.Task {

        public Task(DataBaseType dataBaseType) {
            super(dataBaseType);
        }

        /**
         * 复合/扩展列的占位符改为 CAST(? AS 目标类型)，值统一 setString。
         * 与 postgresqlwriter 的 ?::type 方案同构，但 DuckDB 的 STRUCT/MAP 类型名
         * 含逗号/括号，后缀 :: 写法在部分场景有歧义，用前置 CAST 更稳。
         */
        @Override
        protected boolean hasCustomValueHolders() {
            return true;
        }

        @Override
        protected String calcValueHolder(String columnType) {
            if (columnType == null || columnType.isEmpty()) {
                return "?";
            }
            String upper = columnType.toUpperCase(Locale.ROOT);
            if (upper.startsWith("STRUCT(") || upper.startsWith("MAP(")
                    || upper.startsWith("UNION(") || upper.startsWith("ENUM(")
                    || upper.endsWith("[]") || "JSON".equals(upper)
                    || "HUGEINT".equals(upper) || "UUID".equals(upper)
                    || upper.startsWith("TIMESTAMP WITH TIME ZONE")) {
                return String.format("CAST(? AS %s)", columnType);
            }
            return "?";
        }

        @Override
        protected boolean fillCustomTypeColumn(PreparedStatement preparedStatement, int columnIndex,
                                               int columnSqlType, String typeName, Column column) throws SQLException {
            String upper = typeName == null ? "" : typeName.toUpperCase(Locale.ROOT);
            if (upper.startsWith("MAP(")) {
                throw new SQLException(String.format(
                        "duckdbwriter 暂不支持写入 MAP 类型列（字段类型:[%s]）：JSON 对象无法 CAST 为 MAP。"
                                + "请不同步该字段，或用 querySql/preSql 自行构造 MAP 字面量。", typeName));
            }
            boolean isComplex = columnSqlType == Types.ARRAY || columnSqlType == Types.STRUCT
                    || columnSqlType == Types.TIMESTAMP_WITH_TIMEZONE
                    || (columnSqlType == Types.OTHER && (upper.startsWith("STRUCT(")
                        || upper.startsWith("UNION(") || upper.startsWith("ENUM(")
                        || "JSON".equals(upper) || "HUGEINT".equals(upper) || "UUID".equals(upper)));
            if (isComplex) {
                // 占位符已是 CAST(? AS type)（calcValueHolder），这里只需绑定字符串；
                // NULL 直接 setString(null)，DuckDB CAST(NULL AS ...) 结果为 NULL（实测）
                preparedStatement.setString(columnIndex + 1, column.asString());
                return true;
            }
            return false;
        }

        /**
         * 整批失败后的逐条回退会把每行的异常记成脏数据——对 MAP 不支持这种
         * 「配置/能力问题」会静默丢掉整表数据。这里在进入逐条回退前拦截：
         * 目标列含 MAP 时直接抛错终止作业（与 fillCustomTypeColumn 的报错同口径）。
         */
        @Override
        public void doOneInsert(Connection connection, java.util.List<com.alibaba.datax.common.element.Record> buffer) {
            for (String typeName : this.resultSetMetaData.getRight()) {
                if (typeName != null && typeName.toUpperCase(Locale.ROOT).startsWith("MAP(")) {
                    throw com.alibaba.datax.common.exception.DataXException.asDataXException(
                            com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode.UNSUPPORTED_TYPE,
                            String.format("duckdbwriter 暂不支持写入 MAP 类型列（字段类型:[%s]）："
                                    + "JSON 对象无法 CAST 为 MAP。请不同步该字段，或用 querySql/preSql 自行构造 MAP 字面量。", typeName));
                }
            }
            super.doOneInsert(connection, buffer);
        }
    }
}