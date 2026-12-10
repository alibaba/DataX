package com.alibaba.datax.plugin.reader.duckdbreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.reader.Constant;
import com.alibaba.datax.plugin.rdbms.reader.Key;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * DuckDB 读取扩展：复合/扩展类型统一转字符串，复合类型输出标准 JSON。
 *
 * <p>类型口径（duckdb_jdbc 2.0.1.0 实测的 ResultSetMetaData 行为）：</p>
 * <ul>
 * <li>LIST → Types.ARRAY，STRUCT → Types.STRUCT，MAP/JSON/ENUM/UNION/UUID/HUGEINT → Types.OTHER，
 *     TIMESTAMPTZ → Types.TIMESTAMP_WITH_TIMEZONE，全部不在框架默认分发内；</li>
 * <li>STRUCT 的 getString 输出 {@code {'x': 1, 'y': foo}}，不是合法 JSON；
 *     MAP 的 getString 输出 {@code {a=1}}，同样不是 JSON。
 *     因此 table 模式下对复合列做投影改写 {@code to_json(col)::VARCHAR}，输出标准 JSON；</li>
 * <li>querySql 模式不改写用户 SQL：复合列按驱动 getString 原样传递（STRUCT/MAP 为非 JSON
 *     的引擎原生文本），文档引导用户自行在 SQL 里 to_json；</li>
 * <li>HUGEINT 用 getString 保精度（超出 Long 范围的值走 StringColumn 不丢位）；
 *     TIMESTAMPTZ 按字符串传递保留时区偏移。</li>
 * </ul>
 */
public class DuckdbCommonReader {

    private static final Logger LOG = LoggerFactory.getLogger(DuckdbCommonReader.class);

    /** 复合类型：getString 不是标准 JSON，table 模式投影为 to_json */
    private static boolean isCompositeType(int sqlType, String typeName) {
        if (sqlType == Types.ARRAY || sqlType == Types.STRUCT) {
            return true;
        }
        if (sqlType == Types.OTHER && typeName != null) {
            String upper = typeName.toUpperCase(Locale.ROOT);
            return upper.startsWith("MAP(") || "JSON".equals(upper) || upper.startsWith("UNION(");
        }
        return false;
    }

    /** 扩展标量：按字符串传递即可 */
    private static boolean isStringPassthroughType(int sqlType, String typeName) {
        if (sqlType == Types.TIMESTAMP_WITH_TIMEZONE) {
            return true;
        }
        if (sqlType == Types.OTHER && typeName != null) {
            String upper = typeName.toUpperCase(Locale.ROOT);
            return "HUGEINT".equals(upper) || "UUID".equals(upper) || upper.startsWith("ENUM(");
        }
        return false;
    }

    public static class Job extends CommonRdbmsReader.Job {

        public Job(DataBaseType dataBaseType) {
            super(dataBaseType);
        }

        @Override
        public void init(Configuration originalConfig) {
            super.init(originalConfig);
            rewriteCompositeColumns(originalConfig);
        }

        /**
         * table 模式且显式列清单时，把复合列改写为 to_json(col)::VARCHAR AS col。
         * 改写发生在框架 simplifyConf 之后：column 已归一为逗号分隔字符串，
         * 后续 splitPk 切分/where 拼接都基于该字符串，投影随查询一起生效。
         * column=* 与 querySql 模式不改写（无法安全插投影），复合列按原样文本传递。
         */
        private void rewriteCompositeColumns(Configuration originalConfig) {
            boolean isTableMode = originalConfig.getBool(Constant.IS_TABLE_MODE, false);
            if (!isTableMode) {
                return;
            }
            String column = originalConfig.getString(Key.COLUMN);
            if (StringUtils.isBlank(column) || "*".equals(column.trim())) {
                LOG.warn("duckdbreader: column 为 * 时不改写复合类型投影, LIST/STRUCT/MAP 将按驱动原生文本(非 JSON)传递. "
                        + "如需标准 JSON, 请显式列出列名或改用 querySql 模式自行 to_json.");
                return;
            }

            String jdbcUrl = originalConfig.getString(String.format("%s[0].%s", Constant.CONN_MARK, Key.JDBC_URL));
            String table = originalConfig.getString(String.format("%s[0].%s[0]", Constant.CONN_MARK, Key.TABLE));
            String username = originalConfig.getString(Key.USERNAME);
            String password = originalConfig.getString(Key.PASSWORD);

            Triple<List<String>, List<Integer>, List<String>> meta =
                    DBUtil.getColumnMetaData(DataBaseType.DuckDB, jdbcUrl, username, password, table, column);

            String[] userColumns = column.split(",");
            List<String> projected = new ArrayList<String>(userColumns.length);
            boolean changed = false;
            for (int i = 0; i < userColumns.length; i++) {
                String raw = userColumns[i].trim();
                int sqlType = meta.getMiddle().get(i);
                String typeName = meta.getRight().get(i);
                if (isCompositeType(sqlType, typeName)) {
                    // 仅改写裸列名；常量/表达式原样保留（meta 顺序与 select 列表一致）
                    String bare = raw.replace("\"", "");
                    if (bare.matches("[A-Za-z_][A-Za-z0-9_]*")) {
                        projected.add(String.format("to_json(%s)::VARCHAR AS \"%s\"", raw, bare));
                        changed = true;
                        continue;
                    }
                }
                projected.add(raw);
            }
            if (changed) {
                String newColumn = StringUtils.join(projected, ",");
                originalConfig.set(Key.COLUMN, newColumn);
                LOG.info("duckdbreader: 复合类型列已改写为 JSON 投影: [{}]", newColumn);
            }
        }
    }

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
            int sqlType = metaData.getColumnType(columnIndex);
            String typeName = metaData.getColumnTypeName(columnIndex);
            if (isCompositeType(sqlType, typeName) || isStringPassthroughType(sqlType, typeName)) {
                // table 模式下复合列已被投影为 VARCHAR（走默认分支）；这里覆盖
                // querySql / column=* 场景：按驱动 getString 原样传递（STRUCT/MAP 为引擎原生文本）
                return new StringColumn(rs.getString(columnIndex));
            }
            return null;
        }
    }
}