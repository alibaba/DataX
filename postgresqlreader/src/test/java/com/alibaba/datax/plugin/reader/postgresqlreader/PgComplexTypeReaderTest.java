package com.alibaba.datax.plugin.reader.postgresqlreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.postgresql.util.PGobject;

import java.sql.Array;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Types;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * PostgreSQL 复杂类型读取的单元测试：使用 mock ResultSet 驱动
 * {@link PgCommonRdbmsReader.Task}，覆盖 uuid/json/jsonb/数组/geometry/range/xml
 * 以及 NULL 值、含逗号与 NULL 元素的数组。
 */
@DisplayName("PostgreSQL Reader 复杂类型读取测试")
public class PgComplexTypeReaderTest {

    /** SRID=4326;POINT(1 2) 的十六进制 EWKB */
    private static final String POINT_EWKB_SRID = "0101000020E6100000000000000000F03F0000000000000040";
    /** POINT(1 2)（无 SRID）的十六进制 EWKB */
    private static final String POINT_EWKB_NO_SRID = "0101000000000000000000F03F0000000000000040";
    /** SRID=4326;POINT Z(1 2 5) 的十六进制 EWKB */
    private static final String POINT_Z_EWKB_SRID = "01010000A0E6100000000000000000F03F00000000000000400000000000001440";
    /** SRID=4326;LINESTRING(1 2,3 4) 的十六进制 EWKB */
    private static final String LINESTRING_EWKB_SRID =
            "0102000020E610000002000000000000000000F03F000000000000004000000000000008400000000000001040";

    private PgCommonRdbmsReader.Task task;
    private ResultSet rs;
    private ResultSetMetaData metaData;

    @BeforeEach
    public void setUp() {
        task = new PgCommonRdbmsReader.Task(DataBaseType.PostgreSQL, 0, 0);
        rs = mock(ResultSet.class);
        metaData = mock(ResultSetMetaData.class);
    }

    private void mockColumnType(int index, int sqlType) throws Exception {
        when(metaData.getColumnType(index)).thenReturn(sqlType);
    }

    private static PGobject pgObject(String type, String value) throws Exception {
        PGobject pgObject = new PGobject();
        pgObject.setType(type);
        pgObject.setValue(value);
        return pgObject;
    }

    @Test
    @DisplayName("uuid 列读取为标准字符串，NULL 读取为 null")
    public void testUuid() throws Exception {
        mockColumnType(1, Types.OTHER);
        UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        when(rs.getObject(1)).thenReturn(uuid);
        assertEquals("123e4567-e89b-12d3-a456-426614174000",
                task.buildCustomTypeColumn(rs, 1, metaData).asString());

        mockColumnType(2, Types.OTHER);
        when(rs.getObject(2)).thenReturn(null);
        assertNull(task.buildCustomTypeColumn(rs, 2, metaData).getRawData());
    }

    @Test
    @DisplayName("json/jsonb 列保留原文，不做二次序列化")
    public void testJsonAndJsonb() throws Exception {
        String rawJson = "{ \"a\" : 1, \"b\": [1, 2], \"c\": \"x,y\" }";
        mockColumnType(1, Types.OTHER);
        when(rs.getObject(1)).thenReturn(pgObject("jsonb", rawJson));
        assertEquals(rawJson, task.buildCustomTypeColumn(rs, 1, metaData).asString());

        mockColumnType(2, Types.OTHER);
        when(rs.getObject(2)).thenReturn(pgObject("json", rawJson));
        assertEquals(rawJson, task.buildCustomTypeColumn(rs, 2, metaData).asString());

        mockColumnType(3, Types.OTHER);
        when(rs.getObject(3)).thenReturn(null);
        assertNull(task.buildCustomTypeColumn(rs, 3, metaData).getRawData());
    }

    @Test
    @DisplayName("range 列读取为数据库文本表示")
    public void testRange() throws Exception {
        mockColumnType(1, Types.OTHER);
        when(rs.getObject(1)).thenReturn(pgObject("int4range", "[1,5)"));
        assertEquals("[1,5)", task.buildCustomTypeColumn(rs, 1, metaData).asString());

        mockColumnType(2, Types.OTHER);
        when(rs.getObject(2)).thenReturn(pgObject("tstzrange", "empty"));
        assertEquals("empty", task.buildCustomTypeColumn(rs, 2, metaData).asString());
    }

    @Test
    @DisplayName("数组输出 JSON：无损保留含逗号元素与 NULL 元素")
    public void testArrayWithCommaAndNullElements() throws Exception {
        mockColumnType(1, Types.ARRAY);
        Array array = mock(Array.class);
        when(array.getArray()).thenReturn(new Object[]{"a,b", null, "c"});
        when(rs.getArray(1)).thenReturn(array);

        Column column = task.buildCustomTypeColumn(rs, 1, metaData);
        assertEquals("[\"a,b\",null,\"c\"]", column.asString());
        verify(array).free();
    }

    @Test
    @DisplayName("嵌套数组输出嵌套 JSON")
    public void testNestedArray() throws Exception {
        mockColumnType(1, Types.ARRAY);
        Array array = mock(Array.class);
        when(array.getArray()).thenReturn(new Object[]{new Object[]{1, 2}, new Object[]{3, null}});
        when(rs.getArray(1)).thenReturn(array);

        assertEquals("[[1,2],[3,null]]", task.buildCustomTypeColumn(rs, 1, metaData).asString());
    }

    @Test
    @DisplayName("空数组输出 []，与 NULL 数组区分")
    public void testEmptyArray() throws Exception {
        mockColumnType(1, Types.ARRAY);
        Array array = mock(Array.class);
        when(array.getArray()).thenReturn(new Object[0]);
        when(rs.getArray(1)).thenReturn(array);
        assertEquals("[]", task.buildCustomTypeColumn(rs, 1, metaData).asString());
    }

    @Test
    @DisplayName("数值数组与 NULL 数组")
    public void testNumericAndNullArray() throws Exception {
        mockColumnType(1, Types.ARRAY);
        Array array = mock(Array.class);
        when(array.getArray()).thenReturn(new Long[]{1L, 2L, null});
        when(rs.getArray(1)).thenReturn(array);
        assertEquals("[1,2,null]", task.buildCustomTypeColumn(rs, 1, metaData).asString());

        mockColumnType(2, Types.ARRAY);
        when(rs.getArray(2)).thenReturn(null);
        assertNull(task.buildCustomTypeColumn(rs, 2, metaData).getRawData());
    }

    @Test
    @DisplayName("geometry/geography 列输出 EWKT 并保留 SRID")
    public void testGeometryToEwkt() throws Exception {
        mockColumnType(1, Types.OTHER);
        when(rs.getObject(1)).thenReturn(pgObject("geometry", POINT_EWKB_SRID));
        assertEquals("SRID=4326;POINT(1 2)", task.buildCustomTypeColumn(rs, 1, metaData).asString());

        mockColumnType(2, Types.OTHER);
        when(rs.getObject(2)).thenReturn(pgObject("geography", POINT_EWKB_SRID));
        assertEquals("SRID=4326;POINT(1 2)", task.buildCustomTypeColumn(rs, 2, metaData).asString());

        mockColumnType(3, Types.OTHER);
        when(rs.getObject(3)).thenReturn(pgObject("geometry", POINT_EWKB_NO_SRID));
        assertEquals("POINT(1 2)", task.buildCustomTypeColumn(rs, 3, metaData).asString());

        mockColumnType(4, Types.OTHER);
        when(rs.getObject(4)).thenReturn(pgObject("geometry", POINT_Z_EWKB_SRID));
        assertEquals("SRID=4326;POINT(1 2 5)", task.buildCustomTypeColumn(rs, 4, metaData).asString());

        mockColumnType(5, Types.OTHER);
        when(rs.getObject(5)).thenReturn(pgObject("geometry", LINESTRING_EWKB_SRID));
        assertEquals("SRID=4326;LINESTRING(1 2,3 4)", task.buildCustomTypeColumn(rs, 5, metaData).asString());
    }

    @Test
    @DisplayName("geometry 值已是 EWKT 时原样保留")
    public void testGeometryAlreadyEwkt() throws Exception {
        mockColumnType(1, Types.OTHER);
        when(rs.getObject(1)).thenReturn(pgObject("geometry", "SRID=4326;POINT(1 2)"));
        assertEquals("SRID=4326;POINT(1 2)", task.buildCustomTypeColumn(rs, 1, metaData).asString());
    }

    @Test
    @DisplayName("xml 列读取为字符串")
    public void testSqlXml() throws Exception {
        mockColumnType(1, Types.SQLXML);
        when(rs.getString(1)).thenReturn("<a>1</a>");
        assertEquals("<a>1</a>", task.buildCustomTypeColumn(rs, 1, metaData).asString());

        mockColumnType(2, Types.SQLXML);
        when(rs.getString(2)).thenReturn(null);
        assertNull(task.buildCustomTypeColumn(rs, 2, metaData).getRawData());
    }

    @Test
    @DisplayName("无法识别的 OTHER 对象不做处理，沿用不支持类型报错")
    public void testUnknownOtherObjectNotHandled() throws Exception {
        mockColumnType(1, Types.OTHER);
        when(rs.getObject(1)).thenReturn(new Object());
        assertNull(task.buildCustomTypeColumn(rs, 1, metaData));
    }

    @Test
    @DisplayName("整行读取：复杂类型与普通类型混合，NULL 不计脏数据")
    public void testBuildRecordWithMixedColumns() throws Exception {
        // 列依次为：varchar / uuid / text[] / jsonb / geometry / NULL uuid
        when(metaData.getColumnCount()).thenReturn(6);
        mockColumnType(1, Types.VARCHAR);
        when(rs.getString(1)).thenReturn("plain");
        mockColumnType(2, Types.OTHER);
        when(rs.getObject(2)).thenReturn(UUID.fromString("123e4567-e89b-12d3-a456-426614174000"));
        mockColumnType(3, Types.ARRAY);
        Array array = mock(Array.class);
        when(array.getArray()).thenReturn(new Object[]{"x,y", null});
        when(rs.getArray(3)).thenReturn(array);
        mockColumnType(4, Types.OTHER);
        when(rs.getObject(4)).thenReturn(pgObject("jsonb", "{\"k\":1}"));
        mockColumnType(5, Types.OTHER);
        when(rs.getObject(5)).thenReturn(pgObject("geometry", POINT_EWKB_SRID));
        mockColumnType(6, Types.OTHER);
        when(rs.getObject(6)).thenReturn(null);

        RecordSender sender = mock(RecordSender.class);
        Record record = mock(Record.class);
        when(sender.createRecord()).thenReturn(record);
        TaskPluginCollector collector = mock(TaskPluginCollector.class);

        Record result = new TestableTask().read(sender, rs, metaData, 6, collector);

        ArgumentCaptor<Column> captor = ArgumentCaptor.forClass(Column.class);
        verify(record, times(6)).addColumn(captor.capture());
        List<Column> columns = captor.getAllValues();
        assertEquals("plain", columns.get(0).asString());
        assertEquals("123e4567-e89b-12d3-a456-426614174000", columns.get(1).asString());
        assertEquals("[\"x,y\",null]", columns.get(2).asString());
        assertEquals("{\"k\":1}", columns.get(3).asString());
        assertEquals("SRID=4326;POINT(1 2)", columns.get(4).asString());
        assertNull(columns.get(5).getRawData());
        assertTrue(result == record);
        verify(collector, never()).collectDirtyRecord(any(Record.class), any(Throwable.class));
    }

    @Test
    @DisplayName("不支持的类型仍然报 UNSUPPORTED_TYPE 并计脏数据")
    public void testUnsupportedTypeStillFails() throws Exception {
        mockColumnType(1, Types.OTHER);
        when(rs.getObject(1)).thenReturn(new Object());
        when(metaData.getColumnName(1)).thenReturn("weird");
        when(metaData.getColumnClassName(1)).thenReturn("java.lang.Object");

        RecordSender sender = mock(RecordSender.class);
        Record record = mock(Record.class);
        when(sender.createRecord()).thenReturn(record);
        TaskPluginCollector collector = mock(TaskPluginCollector.class);

        DataXException exception = assertThrows(DataXException.class,
                () -> new TestableTask().read(sender, rs, metaData, 1, collector));
        assertTrue(exception.getMessage().contains("不支持数据库读取这种字段类型"));
        verify(collector).collectDirtyRecord(eq(record), any(Throwable.class));
    }

    /**
     * buildRecord 是跨包 protected 方法，测试内通过子类桥接调用。
     */
    private static final class TestableTask extends PgCommonRdbmsReader.Task {
        TestableTask() {
            super(DataBaseType.PostgreSQL, 0, 0);
        }

        Record read(RecordSender sender, ResultSet rs, ResultSetMetaData metaData,
                    int columnNumber, TaskPluginCollector collector) {
            return buildRecord(sender, rs, metaData, columnNumber, "", collector);
        }
    }
}
