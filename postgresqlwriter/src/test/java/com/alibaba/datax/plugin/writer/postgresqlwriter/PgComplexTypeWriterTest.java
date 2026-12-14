package com.alibaba.datax.plugin.writer.postgresqlwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;

import org.apache.commons.lang3.tuple.ImmutableTriple;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.postgresql.util.PGobject;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * PostgreSQL 复杂类型写入的单元测试：使用 mock PreparedStatement/Connection 驱动
 * {@link PgCommonWriter.Task}，覆盖数组（含逗号/NULL 元素/嵌套）、uuid/jsonb、
 * geometry/geography、xml 的绑定，以及 range 的明确报错。
 */
@DisplayName("PostgreSQL Writer 复杂类型写入测试")
public class PgComplexTypeWriterTest {

    private PgCommonWriter.Task task;
    private PreparedStatement ps;
    private Connection connection;

    @BeforeEach
    public void setUp() throws Exception {
        task = new PgCommonWriter.Task(Configuration.from("{}"));
        ps = mock(PreparedStatement.class);
        connection = mock(Connection.class);
        when(ps.getConnection()).thenReturn(connection);
    }

    private TestableTask taskWithColumns(String... columnNames) {
        TestableTask testableTask = new TestableTask();
        Integer[] sqlTypes = new Integer[columnNames.length];
        Arrays.fill(sqlTypes, Types.OTHER);
        testableTask.metadata(ImmutableTriple.of(
                Arrays.asList(columnNames),
                Arrays.asList(sqlTypes),
                Arrays.asList(columnNames)));
        return testableTask;
    }

    @Test
    @DisplayName("占位符：serial/bigserial/bit 保持原样，char 族走 varchar，geography 走 ST_GeomFromEWKT，其余 ?::type")
    public void testCalcValueHolder() {
        assertEquals("?::int", task.calcValueHolder("serial"));
        assertEquals("?::int8", task.calcValueHolder("bigserial"));
        assertEquals("?::bit varying", task.calcValueHolder("bit"));
        assertEquals("ST_GeomFromEWKT(?)", task.calcValueHolder("geography"));
        assertEquals("?::jsonb", task.calcValueHolder("jsonb"));
        assertEquals("?::uuid", task.calcValueHolder("uuid"));
        assertEquals("?::geometry", task.calcValueHolder("geometry"));
        assertEquals("?::_text", task.calcValueHolder("_text"));
        assertEquals("?::int4", task.calcValueHolder("int4"));
        // char 族类型名不带长度会截断数据（#1928），统一走 varchar
        assertEquals("?::varchar", task.calcValueHolder("char"));
        assertEquals("?::varchar", task.calcValueHolder("character"));
        assertEquals("?::varchar", task.calcValueHolder("bpchar"));
    }

    @Test
    @DisplayName("char/bpchar 列按字符串绑定，配合 ?::varchar 占位符不截断")
    public void testCharColumnBindsString() throws Exception {
        taskWithColumns("c2").fill(ps, 0, Types.CHAR, "bpchar", new StringColumn("01"));
        taskWithColumns("c1").fill(ps, 1, Types.CHAR, "char", new StringColumn("01"));
        verify(ps).setString(1, "01");
        verify(ps).setString(2, "01");
    }

    @Test
    @DisplayName("text[] 按 JSON 数组绑定：保留含逗号元素与 NULL 元素")
    public void testTextArrayWithCommaAndNullElements() throws Exception {
        Array array = mock(Array.class);
        when(connection.createArrayOf(eq("text"), any(Object[].class))).thenReturn(array);

        taskWithColumns("tags").fill(ps, 0, Types.ARRAY, "_text",
                new StringColumn("[\"a,b\",null,\"c\"]"));

        ArgumentCaptor<Object[]> captor = ArgumentCaptor.forClass(Object[].class);
        verify(connection).createArrayOf(eq("text"), captor.capture());
        assertArrayEquals(new Object[]{"a,b", null, "c"}, captor.getValue());
        verify(ps).setArray(1, array);
    }

    @Test
    @DisplayName("嵌套 int4[] 递归转为多维 Object[]")
    public void testNestedIntArray() throws Exception {
        Array array = mock(Array.class);
        when(connection.createArrayOf(eq("int4"), any(Object[].class))).thenReturn(array);

        taskWithColumns("matrix").fill(ps, 0, Types.ARRAY, "_int4",
                new StringColumn("[[1,2],[3,null]]"));

        ArgumentCaptor<Object[]> captor = ArgumentCaptor.forClass(Object[].class);
        verify(connection).createArrayOf(eq("int4"), captor.capture());
        Object[] actual = captor.getValue();
        assertEquals(2, actual.length);
        assertArrayEquals(new Object[]{1, 2}, (Object[]) actual[0]);
        assertArrayEquals(new Object[]{3, null}, (Object[]) actual[1]);
        verify(ps).setArray(1, array);
    }

    @Test
    @DisplayName("数组列为 NULL/空白/JSON null 时绑定 SQL NULL")
    public void testNullArray() throws Exception {
        taskWithColumns("tags").fill(ps, 0, Types.ARRAY, "_text", new StringColumn((String) null));
        taskWithColumns("tags").fill(ps, 1, Types.ARRAY, "_text", new StringColumn(""));
        taskWithColumns("tags").fill(ps, 2, Types.ARRAY, "_text", new StringColumn("null"));

        verify(ps).setNull(1, Types.ARRAY);
        verify(ps).setNull(2, Types.ARRAY);
        verify(ps).setNull(3, Types.ARRAY);
        verify(ps, never()).setArray(eq(1), any(Array.class));
        verifyNoInteractions(connection);
    }

    @Test
    @DisplayName("空数组 [] 绑定为空数组而不是 NULL")
    public void testEmptyArray() throws Exception {
        Array array = mock(Array.class);
        when(connection.createArrayOf(eq("text"), any(Object[].class))).thenReturn(array);

        taskWithColumns("tags").fill(ps, 0, Types.ARRAY, "_text", new StringColumn("[]"));

        ArgumentCaptor<Object[]> captor = ArgumentCaptor.forClass(Object[].class);
        verify(connection).createArrayOf(eq("text"), captor.capture());
        assertEquals(0, captor.getValue().length);
        verify(ps).setArray(1, array);
        verify(ps, never()).setNull(eq(1), anyInt());
    }

    @Test
    @DisplayName("数组值不是合法 JSON 数组时明确报错")
    public void testInvalidArrayJson() throws Exception {
        SQLException exception = assertThrows(SQLException.class,
                () -> taskWithColumns("tags").fill(ps, 0, Types.ARRAY, "_text",
                        new StringColumn("a,b,c")));
        assertTrue(exception.getMessage().contains("JSON 数组"));
        assertTrue(exception.getMessage().contains("tags"));
        verify(ps, never()).setArray(eq(1), any(Array.class));
    }

    @Test
    @DisplayName("jsonb/uuid 以 PGobject 原文绑定，配合 ?::type 强转")
    public void testJsonbAndUuid() throws Exception {
        String rawJson = "{\"k\": [1, 2], \"s\": \"x,y\"}";
        taskWithColumns("payload").fill(ps, 0, Types.OTHER, "jsonb", new StringColumn(rawJson));
        taskWithColumns("id").fill(ps, 1, Types.OTHER, "uuid",
                new StringColumn("123e4567-e89b-12d3-a456-426614174000"));

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(ps).setObject(eq(1), captor.capture());
        verify(ps).setObject(eq(2), captor.capture());
        List<Object> bound = captor.getAllValues();
        PGobject jsonb = (PGobject) bound.get(0);
        assertEquals("jsonb", jsonb.getType());
        assertEquals(rawJson, jsonb.getValue());
        PGobject uuid = (PGobject) bound.get(1);
        assertEquals("uuid", uuid.getType());
        assertEquals("123e4567-e89b-12d3-a456-426614174000", uuid.getValue());
    }

    @Test
    @DisplayName("OTHER 类型 NULL/空白绑定 SQL NULL")
    public void testNullOther() throws Exception {
        taskWithColumns("payload").fill(ps, 0, Types.OTHER, "jsonb", new StringColumn((String) null));
        taskWithColumns("id").fill(ps, 1, Types.OTHER, "uuid", new StringColumn(""));

        verify(ps).setNull(1, Types.OTHER);
        verify(ps).setNull(2, Types.OTHER);
    }

    @Test
    @DisplayName("geography 以 EWKT 文本绑定 ST_GeomFromEWKT(?)，保留 SRID；NULL 绑定 null")
    public void testGeography() throws Exception {
        taskWithColumns("geo").fill(ps, 0, Types.OTHER, "geography",
                new StringColumn("SRID=4326;POINT(1 2)"));
        verify(ps).setString(1, "SRID=4326;POINT(1 2)");

        taskWithColumns("geo").fill(ps, 1, Types.OTHER, "geography", new StringColumn((String) null));
        verify(ps).setString(2, null);
    }

    @Test
    @DisplayName("geometry 以 EWKT 原文绑定 PGobject，配合 ?::geometry 保留 SRID")
    public void testGeometry() throws Exception {
        taskWithColumns("geom").fill(ps, 0, Types.OTHER, "geometry",
                new StringColumn("SRID=4326;POINT(1 2)"));

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(ps).setObject(eq(1), captor.capture());
        PGobject pgObject = (PGobject) captor.getValue();
        assertEquals("geometry", pgObject.getType());
        assertEquals("SRID=4326;POINT(1 2)", pgObject.getValue());
    }

    @Test
    @DisplayName("range 类型暂不支持写入：明确报错而不是静默写脏数据")
    public void testRangeRejected() throws Exception {
        for (String rangeType : Arrays.asList("int4range", "int8range", "numrange",
                "tsrange", "tstzrange", "daterange")) {
            PreparedStatement rangePs = mock(PreparedStatement.class);
            DataXException exception = assertThrows(DataXException.class,
                    () -> taskWithColumns("r").fill(rangePs, 0, Types.OTHER, rangeType,
                            new StringColumn("[1,5)")));
            assertTrue(exception.getMessage().contains("range"), exception.getMessage());
            assertTrue(exception.getMessage().contains(rangeType), exception.getMessage());
            assertTrue(exception.getMessage().contains("r"), exception.getMessage());
            verifyNoInteractions(rangePs);
        }
    }

    @Test
    @DisplayName("xml 列绑定字符串，NULL 绑定 SQL NULL")
    public void testSqlXml() throws Exception {
        taskWithColumns("doc").fill(ps, 0, Types.SQLXML, "xml", new StringColumn("<a>1</a>"));
        verify(ps).setString(1, "<a>1</a>");

        taskWithColumns("doc").fill(ps, 1, Types.SQLXML, "xml", new StringColumn((String) null));
        verify(ps).setNull(2, Types.SQLXML);
    }

    @Test
    @DisplayName("其余不支持的类型仍然报 UNSUPPORTED_TYPE")
    public void testUnsupportedTypeStillFails() throws Exception {
        TestableTask testableTask = new TestableTask();
        testableTask.metadata(ImmutableTriple.of(
                Arrays.asList("weird"),
                Arrays.asList(Types.JAVA_OBJECT),
                Arrays.asList("java.lang.Object")));

        DataXException exception = assertThrows(DataXException.class,
                () -> testableTask.fill(ps, 0, Types.JAVA_OBJECT, "java.lang.Object",
                        new StringColumn("x")));
        assertTrue(exception.getMessage().contains("不支持数据库写入这种字段类型"));
    }

    /**
     * fillPreparedStatementColumnType 与 resultSetMetaData 是跨包 protected 成员，
     * 测试内通过子类桥接访问。
     */
    private static final class TestableTask extends PgCommonWriter.Task {
        TestableTask() {
            super(Configuration.from("{}"));
        }

        void metadata(Triple<List<String>, List<Integer>, List<String>> metaData) {
            this.resultSetMetaData = metaData;
        }

        void fill(PreparedStatement preparedStatement, int columnIndex, int columnSqlType,
                  String typeName, Column column) throws SQLException {
            fillPreparedStatementColumnType(preparedStatement, columnIndex, columnSqlType, typeName, column);
        }
    }
}
