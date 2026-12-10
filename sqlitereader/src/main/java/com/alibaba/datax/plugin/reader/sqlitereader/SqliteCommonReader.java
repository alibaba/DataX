package com.alibaba.datax.plugin.reader.sqlitereader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;

import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;

/**
 * SQLite 读取扩展：DATE/TIME 列改按字符串读取。
 *
 * <p>SQLite 是动态类型：DATE/TIME 声明不约束存储形态，同一列可能混存
 * 文本日期（外部工具写入）与 epoch 毫秒（xerial 默认 setDate 行为）。
 * 驱动 getDate/getTime 只对单一形态可靠，对混存数据抛 "Error parsing date/time"
 * （sqlite-jdbc 3.55.0.0 实测）。这里统一 getString 交给下游按 DataX 时间格式解析，
 * 与 txtfilereader 等文本源的时间处理口径一致。</p>
 *
 * <p>TIMESTAMP 不在此列：xerial 的 getTimestamp 对文本与 epoch 两种形态都能解析（实测），
 * 走框架默认分支保留 DateColumn 语义。</p>
 */
public class SqliteCommonReader {

    public static class Task extends CommonRdbmsReader.Task {

        public Task(DataBaseType dataBaseType) {
            super(dataBaseType);
        }

        public Task(DataBaseType dataBaseType, int taskGroupId, int taskId) {
            super(dataBaseType, taskGroupId, taskId);
        }

        @Override
        protected Column buildColumnOverride(ResultSet rs, int columnIndex,
                                             ResultSetMetaData metaData) throws SQLException {
            int type = metaData.getColumnType(columnIndex);
            if (type == Types.DATE || type == Types.TIME) {
                return new StringColumn(rs.getString(columnIndex));
            }
            return null;
        }
    }
}