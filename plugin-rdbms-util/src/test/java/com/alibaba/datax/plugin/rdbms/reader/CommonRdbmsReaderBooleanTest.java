package com.alibaba.datax.plugin.rdbms.reader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.junit.Test;

import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Types;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class CommonRdbmsReaderBooleanTest {

    @Test
    public void distinguishesNullFromFalseForBooleanAndBit() throws Exception {
        CommonRdbmsReader.Task reader = new CommonRdbmsReader.Task(DataBaseType.MySql);
        for (int type : new int[]{Types.BOOLEAN, Types.BIT}) {
            ResultSet rs = mock(ResultSet.class);
            ResultSetMetaData metadata = mock(ResultSetMetaData.class);
            when(metadata.getColumnType(1)).thenReturn(type);
            when(metadata.getColumnType(2)).thenReturn(type);
            when(metadata.getColumnType(3)).thenReturn(type);
            when(rs.getBoolean(1)).thenReturn(false);
            when(rs.getBoolean(2)).thenReturn(false);
            when(rs.getBoolean(3)).thenReturn(true);
            when(rs.wasNull()).thenReturn(true, false, false);

            Record row = reader.buildRecord(new CollectingRecordSender(), rs, metadata,
                    3, "", TestCollectors.noDirty());

            assertEquals(Column.Type.BOOL, row.getColumn(0).getType());
            assertNull(row.getColumn(0).asBoolean());
            assertEquals(Boolean.FALSE, row.getColumn(1).asBoolean());
            assertEquals(Boolean.TRUE, row.getColumn(2).asBoolean());
        }
    }
}
