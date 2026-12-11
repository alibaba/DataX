package com.alibaba.datax.plugin.rdbms.writer;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.apache.commons.lang3.tuple.ImmutableTriple;
import org.junit.Test;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Arrays;

import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyZeroInteractions;

/**
 * 校验复杂类型扩展钩子的默认行为：未覆盖钩子的数据库插件（mysql/oracle 等）
 * 遇到不支持的类型时，仍然与原有逻辑一致地报 UNSUPPORTED_TYPE。
 */
public class CommonRdbmsWriterCustomTypeHookTest {

    private CommonRdbmsWriter.Task taskWithMetaData(CommonRdbmsWriter.Task task) {
        task.resultSetMetaData = ImmutableTriple.of(
                Arrays.asList("weird"),
                Arrays.asList(Types.OTHER),
                Arrays.asList("jsonb"));
        return task;
    }

    @Test
    public void defaultHookKeepsUnsupportedTypeError() throws Exception {
        CommonRdbmsWriter.Task task = taskWithMetaData(new CommonRdbmsWriter.Task(DataBaseType.MySql));
        PreparedStatement ps = mock(PreparedStatement.class);

        try {
            task.fillPreparedStatementColumnType(ps, 0, Types.OTHER, "jsonb", new StringColumn("{}"));
            fail("should throw DataXException for unsupported type");
        } catch (DataXException e) {
            assertTrue(e.getMessage().contains("不支持数据库写入这种字段类型"));
        }
        verifyZeroInteractions(ps);
    }

    @Test
    public void overriddenHookHandlesCustomType() throws Exception {
        CommonRdbmsWriter.Task task = taskWithMetaData(new CommonRdbmsWriter.Task(DataBaseType.PostgreSQL) {
            @Override
            protected boolean fillCustomTypeColumn(PreparedStatement preparedStatement, int columnIndex,
                                                   int columnSqlType, String typeName, Column column) throws SQLException {
                preparedStatement.setString(columnIndex + 1, column.asString());
                return true;
            }
        });
        PreparedStatement ps = mock(PreparedStatement.class);

        task.fillPreparedStatementColumnType(ps, 0, Types.OTHER, "jsonb", new StringColumn("{}"));

        verify(ps).setString(1, "{}");
    }
}
