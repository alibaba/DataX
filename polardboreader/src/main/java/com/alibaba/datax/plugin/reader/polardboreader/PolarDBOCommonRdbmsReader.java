package com.alibaba.datax.plugin.reader.polardboreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.fastjson2.JSON;

import org.postgis.GeometryBuilder;
import com.aliyun.polardb2.util.PGobject;

import java.sql.Array;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * PolarDB-O 复杂类型读取扩展：在通用 RDBMS 读取逻辑之外，额外支持
 * uuid、json/jsonb、数组、geometry/geography、xml、range 等类型，
 * 统一转换为 DataX 内部的 String 类型传递给下游 Writer。
 */
public class PolarDBOCommonRdbmsReader {

    public static class Task extends CommonRdbmsReader.Task {

        public Task(DataBaseType dataBaseType) {
            super(dataBaseType);
        }

        public Task(DataBaseType dataBaseType, int taskGroupId, int taskId) {
            super(dataBaseType, taskGroupId, taskId);
        }

        @Override
        protected Column buildCustomTypeColumn(ResultSet rs, int columnIndex,
                                               ResultSetMetaData metaData) throws SQLException {
            switch (metaData.getColumnType(columnIndex)) {
                case Types.SQLXML:
                    return new StringColumn(rs.getString(columnIndex));
                case Types.ARRAY:
                    return buildArrayColumn(rs, columnIndex);
                case Types.OTHER:
                    return buildOtherColumn(rs, columnIndex);
                default:
                    return null;
            }
        }

        /**
         * 数组统一输出为 JSON 文本，如 ["a,b",null,[1,2]]。
         * 借助 JSON 转义无损保留含逗号/引号的元素、NULL 元素与嵌套数组，
         * 避免使用分隔符拼接数组造成的数据损坏。
         */
        private Column buildArrayColumn(ResultSet rs, int columnIndex) throws SQLException {
            Array array = rs.getArray(columnIndex);
            if (array == null) {
                return new StringColumn(null);
            }
            return new StringColumn(JSON.toJSONString(arrayValues(array)));
        }

        private Object arrayValues(Array array) throws SQLException {
            if (array == null) {
                return null;
            }
            try {
                switch (array.getBaseType()) {
                    case Types.DATE:
                    case Types.TIME:
                    case Types.TIMESTAMP:
                        // JDBC text preserves fractional seconds and offsets. Serializing java.sql.Timestamp
                        // directly produces epoch milliseconds, which createArrayOf cannot write back.
                        try (ResultSet elements = array.getResultSet()) {
                            List<Object> values = new ArrayList<>();
                            boolean nested = elements.getMetaData().getColumnType(2) == Types.ARRAY;
                            while (elements.next()) {
                                values.add(nested ? arrayValues(elements.getArray(2)) : elements.getString(2));
                            }
                            return values;
                        }
                    default:
                        return array.getArray();
                }
            } finally {
                array.free();
            }
        }

        private Column buildOtherColumn(ResultSet rs, int columnIndex) throws SQLException {
            Object value = rs.getObject(columnIndex);
            if (value == null) {
                return new StringColumn(null);
            }
            if (value instanceof UUID) {
                return new StringColumn(value.toString());
            }
            if (value instanceof PGobject) {
                PGobject pgObject = (PGobject) value;
                String typeName = pgObject.getType();
                if ("geometry".equalsIgnoreCase(typeName) || "geography".equalsIgnoreCase(typeName)) {
                    return new StringColumn(toEwkt(pgObject.getValue(), columnIndex));
                }
                // json/jsonb/range/inet 等：直接输出数据库的文本表示
                return new StringColumn(pgObject.getValue());
            }
            // 其余无法识别的 OTHER 类型保持原有的不支持报错
            return null;
        }

        /**
         * PostGIS 列经 JDBC 读出的默认文本是十六进制 EWKB，这里转换为 EWKT
         * （如 SRID=4326;POINT(1 2)），保留 SRID，且可被 PolarDBOWriter 直接写回。
         */
        private String toEwkt(String value, int columnIndex) throws SQLException {
            if (value == null) {
                return null;
            }
            try {
                return GeometryBuilder.geomFromString(value).toString();
            } catch (SQLException e) {
                throw new SQLException(String.format(
                        "Fail to convert PostGIS geometry/geography value of column %d to EWKT.", columnIndex), e);
            }
        }
    }
}
