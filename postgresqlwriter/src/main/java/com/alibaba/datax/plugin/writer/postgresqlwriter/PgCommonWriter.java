package com.alibaba.datax.plugin.writer.postgresqlwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;

import org.apache.commons.lang3.StringUtils;
import org.postgresql.util.PGobject;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * PostgreSQL 复杂类型写入扩展：在通用 RDBMS 写入逻辑之外，额外支持
 * uuid、json/jsonb、数组、geometry/geography、xml 等类型，
 * 并继承 {@link PostgresqlWriter.PgWriterTask} 的 insert/upsert 写入路径。
 * range 类型暂不支持写入，给出明确报错而不是静默写入脏数据。
 */
public class PgCommonWriter {

    public static class Task extends PostgresqlWriter.PgWriterTask {

        /** PostgreSQL 内置 range 类型，暂不支持写入 */
        private static final Set<String> RANGE_TYPE_NAMES = new HashSet<String>(Arrays.asList(
                "int4range", "int8range", "numrange", "tsrange", "tstzrange", "daterange"));

        public Task(Configuration writerSliceConfig) {
            super(writerSliceConfig);
        }

        @Override
        protected PreparedStatement fillPreparedStatementColumnType(PreparedStatement statement, int columnIndex,
                int columnSqlType, String typeName, Column column) throws SQLException {
            // pgjdbc 将 bool 和 bit 都映射为 Types.BIT，按类型名区分以保留原生 bool 的绑定方式。
            if (column.getType() == Column.Type.BOOL && (columnSqlType == Types.SMALLINT
                    || (columnSqlType == Types.BIT && "bit".equalsIgnoreCase(typeName)))) {
                Long value = column.asLong();
                if (value == null) {
                    // 让 SQL 占位符确定 NULL 的类型，避免 pgjdbc 将 Types.BIT 绑定为 bool。
                    statement.setNull(columnIndex + 1, Types.NULL);
                } else {
                    statement.setString(columnIndex + 1, value.toString());
                }
                return statement;
            }
            return super.fillPreparedStatementColumnType(statement, columnIndex, columnSqlType, typeName, column);
        }

        // 占位符沿用 PostgresqlWriterUtil.valueHolder（含 geography 的 ST_GeomFromEWKT(?)），
        // insert 与 upsert 两条路径共用。

        @Override
        protected boolean fillCustomTypeColumn(PreparedStatement preparedStatement, int columnIndex,
                                               int columnSqlType, String typeName, Column column) throws SQLException {
            switch (columnSqlType) {
                case Types.SQLXML:
                    String xml = column.asString();
                    if (xml == null) {
                        preparedStatement.setNull(columnIndex + 1, Types.SQLXML);
                    } else {
                        preparedStatement.setString(columnIndex + 1, xml);
                    }
                    return true;
                case Types.ARRAY:
                    fillArrayColumn(preparedStatement, columnIndex, typeName, column);
                    return true;
                case Types.OTHER:
                    fillOtherColumn(preparedStatement, columnIndex, typeName, column);
                    return true;
                default:
                    return false;
            }
        }

        /**
         * 数组列按 JSON 数组文本绑定（与 PostgresqlReader 的数组输出格式一致），
         * 如 ["a,b",null,[1,2]]，经 Connection.createArrayOf 转为数据库数组，
         * 无损保留含逗号/引号的元素、NULL 元素与嵌套数组。
         */
        private void fillArrayColumn(PreparedStatement preparedStatement, int columnIndex,
                                     String typeName, Column column) throws SQLException {
            String value = column.asString();
            if (StringUtils.isBlank(value)) {
                preparedStatement.setNull(columnIndex + 1, Types.ARRAY);
                return;
            }
            List<Object> elements;
            try {
                elements = JSON.parseArray(value, Object.class);
            } catch (Exception e) {
                throw new SQLException(String.format(
                        "写入数组字段失败，值不是合法的 JSON 数组. 字段名:[%s], 字段类型:[%s], 值:[%s]. 请使用 JSON 数组格式（如 [\"a\",null,[1,2]]）.",
                        columnName(columnIndex), typeName, value), e);
            }
            if (elements == null) {
                preparedStatement.setNull(columnIndex + 1, Types.ARRAY);
                return;
            }
            Object[] javaElements = new Object[elements.size()];
            for (int i = 0; i < elements.size(); i++) {
                javaElements[i] = toJavaArray(elements.get(i));
            }
            Connection connection = preparedStatement.getConnection();
            Array array = connection.createArrayOf(elementTypeName(typeName), javaElements);
            preparedStatement.setArray(columnIndex + 1, array);
        }

        /**
         * 嵌套 JSON 数组递归转为 Object[]，供 createArrayOf 构造多维数组。
         */
        private Object toJavaArray(Object value) {
            if (value instanceof JSONArray) {
                JSONArray jsonArray = (JSONArray) value;
                Object[] nested = new Object[jsonArray.size()];
                for (int i = 0; i < jsonArray.size(); i++) {
                    nested[i] = toJavaArray(jsonArray.get(i));
                }
                return nested;
            }
            return value;
        }

        /**
         * PG 数组类型名形如 _int4/_text，去掉前缀下划线即元素类型名。
         */
        private String elementTypeName(String typeName) throws SQLException {
            if (StringUtils.isBlank(typeName)) {
                throw new SQLException("无法识别数组字段的目标类型名，不能构造数据库数组.");
            }
            return typeName.startsWith("_") ? typeName.substring(1) : typeName;
        }

        private void fillOtherColumn(PreparedStatement preparedStatement, int columnIndex,
                                     String typeName, Column column) throws SQLException {
            if (typeName != null && RANGE_TYPE_NAMES.contains(typeName.toLowerCase(Locale.ROOT))) {
                throw DataXException.asDataXException(DBUtilErrorCode.UNSUPPORTED_TYPE,
                        String.format(
                                "您的配置文件中的列配置信息有误. 因为DataX 暂不支持写入 PostgreSQL range 类型字段. 字段名:[%s], 字段类型:[%s]. 请尝试使用数据库函数将其转换为支持的类型或者不同步该字段.",
                                columnName(columnIndex), typeName));
            }
            String value = column.asString();
            if ("geography".equalsIgnoreCase(typeName)) {
                // 占位符为 ST_GeomFromEWKT(?)，直接绑定 EWKT 文本，保留 SRID
                preparedStatement.setString(columnIndex + 1, value);
                return;
            }
            if (StringUtils.isBlank(value)) {
                preparedStatement.setNull(columnIndex + 1, Types.OTHER);
                return;
            }
            // uuid/json/jsonb/geometry 等：以 PGobject 绑定原文，配合 ?::type 强转写入同类型列
            PGobject pgObject = new PGobject();
            pgObject.setType(typeName);
            pgObject.setValue(value);
            preparedStatement.setObject(columnIndex + 1, pgObject);
        }

        private String columnName(int columnIndex) {
            if (this.resultSetMetaData != null && this.resultSetMetaData.getLeft() != null
                    && columnIndex < this.resultSetMetaData.getLeft().size()) {
                return this.resultSetMetaData.getLeft().get(columnIndex);
            }
            return String.valueOf(columnIndex + 1);
        }
    }
}
