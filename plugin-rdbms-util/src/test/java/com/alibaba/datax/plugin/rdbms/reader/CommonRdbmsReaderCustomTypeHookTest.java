package com.alibaba.datax.plugin.rdbms.reader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.junit.Test;

import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Matchers.any;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 校验复杂类型扩展钩子的默认行为：未覆盖钩子的数据库插件（mysql/oracle 等）
 * 遇到不支持的类型时，仍然与原有逻辑一致地报 UNSUPPORTED_TYPE 并计脏数据。
 */
public class CommonRdbmsReaderCustomTypeHookTest {

    @Test
    public void defaultHookKeepsUnsupportedTypeError() throws Exception {
        CommonRdbmsReader.Task task = new CommonRdbmsReader.Task(DataBaseType.MySql);
        ResultSet rs = mock(ResultSet.class);
        ResultSetMetaData metaData = mock(ResultSetMetaData.class);
        when(metaData.getColumnType(1)).thenReturn(Types.OTHER);
        when(metaData.getColumnName(1)).thenReturn("weird");
        when(metaData.getColumnClassName(1)).thenReturn("java.lang.Object");
        when(rs.getObject(1)).thenReturn(new Object());

        RecordSender sender = mock(RecordSender.class);
        Record record = mock(Record.class);
        when(sender.createRecord()).thenReturn(record);
        TaskPluginCollector collector = mock(TaskPluginCollector.class);

        // 默认钩子不处理任何类型
        assertNull(task.buildCustomTypeColumn(rs, 1, metaData));

        try {
            task.buildRecord(sender, rs, metaData, 1, "", collector);
            fail("should throw DataXException for unsupported type");
        } catch (DataXException e) {
            assertTrue(e.getMessage().contains("不支持数据库读取这种字段类型"));
        }
        verify(collector).collectDirtyRecord(eq(record), any(Throwable.class));
    }

    @Test
    public void overriddenHookHandlesCustomType() throws Exception {
        CommonRdbmsReader.Task task = new CommonRdbmsReader.Task(DataBaseType.PostgreSQL) {
            @Override
            protected Column buildCustomTypeColumn(ResultSet rs, int columnIndex,
                                                   ResultSetMetaData metaData) throws SQLException {
                return new StringColumn("custom");
            }
        };
        ResultSet rs = mock(ResultSet.class);
        ResultSetMetaData metaData = mock(ResultSetMetaData.class);
        when(metaData.getColumnType(1)).thenReturn(Types.OTHER);

        RecordSender sender = mock(RecordSender.class);
        Record record = mock(Record.class);
        when(sender.createRecord()).thenReturn(record);
        TaskPluginCollector collector = mock(TaskPluginCollector.class);

        task.buildRecord(sender, rs, metaData, 1, "", collector);

        verify(record).addColumn(any(StringColumn.class));
        verify(collector, never()).collectDirtyRecord(any(Record.class), any(Throwable.class));
        assertEquals("custom", task.buildCustomTypeColumn(rs, 1, metaData).asString());
    }
}
