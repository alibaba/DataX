package com.alibaba.datax.plugin.rdbms.writer;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.junit.Test;

import java.sql.PreparedStatement;
import java.sql.Types;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

public class CommonRdbmsWriterBooleanTest {

    @Test
    public void bindsNullableBooleanValues() throws Exception {
        checkBindings(DataBaseType.PostgreSQL, Types.BOOLEAN, "bool");
    }

    @Test
    public void bindsNullableBitValuesInMysqlAndMariaDb() throws Exception {
        checkBindings(DataBaseType.MySql, Types.BIT, "BIT");
        checkBindings(DataBaseType.MariaDB, Types.BIT, "BIT");
    }

    @Test
    public void keepsStringBindingForOtherBitColumns() throws Exception {
        CommonRdbmsWriter.Task writer = new CommonRdbmsWriter.Task(DataBaseType.SQLServer);
        PreparedStatement statement = mock(PreparedStatement.class);

        writer.fillPreparedStatementColumnType(statement, 0, Types.BIT, "bit", new StringColumn("1"));

        verify(statement).setString(1, "1");
        verifyNoMoreInteractions(statement);
    }

    private void checkBindings(DataBaseType database, int type, String typeName) throws Exception {
        CommonRdbmsWriter.Task writer = new CommonRdbmsWriter.Task(database);
        PreparedStatement statement = mock(PreparedStatement.class);

        writer.fillPreparedStatementColumnType(statement, 0, type, typeName, new BoolColumn());
        writer.fillPreparedStatementColumnType(statement, 1, type, typeName, new BoolColumn(false));
        writer.fillPreparedStatementColumnType(statement, 2, type, typeName, new BoolColumn(true));

        verify(statement).setNull(1, type);
        verify(statement).setBoolean(2, false);
        verify(statement).setBoolean(3, true);
        verifyNoMoreInteractions(statement);
    }
}
