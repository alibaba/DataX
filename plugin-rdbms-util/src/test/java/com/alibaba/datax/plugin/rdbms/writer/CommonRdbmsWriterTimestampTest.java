package com.alibaba.datax.plugin.rdbms.writer;

import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.junit.Test;

import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.sql.Types;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

public class CommonRdbmsWriterTimestampTest {

    private final CommonRdbmsWriter.Task writer = new CommonRdbmsWriter.Task(DataBaseType.MySql);

    @Test
    public void bindsFractionalSecondsReadFromJdbc() throws Exception {
        Timestamp source = Timestamp.valueOf("2026-06-24 14:00:26.025671");
        PreparedStatement statement = mock(PreparedStatement.class);

        writer.fillPreparedStatementColumnType(statement, 0, Types.TIMESTAMP,
                "TIMESTAMP", new DateColumn(source));

        verify(statement).setTimestamp(1, source);
    }

    @Test
    public void bindsLegacyMillisecondValuesAndNulls() throws Exception {
        Timestamp source = Timestamp.valueOf("2026-06-24 14:00:26.025");
        PreparedStatement statement = mock(PreparedStatement.class);

        writer.fillPreparedStatementColumnType(statement, 0, Types.TIMESTAMP,
                "TIMESTAMP", new DateColumn(source.getTime()));
        writer.fillPreparedStatementColumnType(statement, 1, Types.TIMESTAMP,
                "TIMESTAMP", new DateColumn((Timestamp) null));

        verify(statement).setTimestamp(1, source);
        verify(statement).setTimestamp(2, null);
    }
}
