package com.alibaba.datax.plugin.reader.polardboreader;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.DriverLoaderTestSupport;
import com.alibaba.datax.plugin.rdbms.reader.util.OriginalConfPretreatmentUtil;
import com.alibaba.datax.plugin.rdbms.reader.util.SingleTableSplitUtil;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.util.RdbmsRangeSplitWrap;
import com.aliyun.polardb2.util.PGobject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.net.URLClassLoader;
import java.sql.Array;
import java.sql.DriverManager;
import java.sql.JDBCType;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public class PolarDBOReaderTest {
    @Test
    void registeredDriverAcceptsPolarDbUrls() throws Exception {
        String url = "jdbc:polardb://localhost:5432/test";
        Class<?> driver = Class.forName(DataBaseType.PolarDBO.getDriverClassName());
        assertEquals(driver, DriverManager.getDriver(url).getClass());
        assertFalse(DriverManager.getDriver(url).acceptsURL("jdbc:postgresql://localhost:5432/test"));
        assertFalse(DriverManager.getDriver(url).acceptsURL("jdbc:polardb2://localhost:5432/test"));
    }

    @ParameterizedTest
    @CsvSource({"DATE,2024-02-29", "TIME,13:45:06.123456", "TIMESTAMP,2025-01-02 13:45:06.123456"})
    void readsTemporalArrayAsJdbcText(JDBCType type, String text) throws SQLException {
        ResultSet elements = mock(ResultSet.class);
        int sqlType = type.getVendorTypeNumber();
        Array array = jdbcArray(sqlType, sqlType, elements);
        when(elements.next()).thenReturn(true, true, false);
        when(elements.getString(2)).thenReturn(text, (String) null);

        assertEquals("[\"" + text + "\",null]", readArrayColumn(array));
        verify(elements).close();
        verify(array).free();
    }

    @Test
    void preservesNullSubarrayAndNullElement() throws SQLException {
        ResultSet outer = mock(ResultSet.class);
        ResultSet inner = mock(ResultSet.class);
        Array matrix = jdbcArray(Types.TIMESTAMP, Types.ARRAY, outer);
        Array row = jdbcArray(Types.TIMESTAMP, Types.TIMESTAMP, inner);
        when(outer.next()).thenReturn(true, true, false);
        when(outer.getArray(2)).thenReturn(null, row);
        when(inner.next()).thenReturn(true, true, false);
        when(inner.getString(2)).thenReturn("2025-01-02 13:45:06", (String) null);

        assertEquals("[null,[\"2025-01-02 13:45:06\",null]]", readArrayColumn(matrix));
        verify(inner).close();
        verify(row).free();
        verify(outer).close();
        verify(matrix).free();
        assertNull(readArrayColumn(null));
    }

    private static Array jdbcArray(int baseType, int valueType, ResultSet elements) throws SQLException {
        Array array = mock(Array.class);
        ResultSetMetaData meta = mock(ResultSetMetaData.class);
        when(array.getBaseType()).thenReturn(baseType);
        when(array.getResultSet()).thenReturn(elements);
        when(elements.getMetaData()).thenReturn(meta);
        when(meta.getColumnType(2)).thenReturn(valueType);
        return array;
    }

    private static String readArrayColumn(Array array) throws SQLException {
        PolarDBOCommonRdbmsReader.Task task = new PolarDBOCommonRdbmsReader.Task(DataBaseType.PolarDBO, 0, 0);
        ResultSet rows = mock(ResultSet.class);
        ResultSetMetaData columns = mock(ResultSetMetaData.class);
        when(columns.getColumnType(1)).thenReturn(Types.ARRAY);
        when(rows.getArray(1)).thenReturn(array);
        return task.buildCustomTypeColumn(rows, 1, columns).asString();
    }

    @Test
    void escapesQuotesInStringSplitBounds() {
        assertEquals(Collections.singletonList(" ('a''b' <= id AND id <= 'a''z') "),
                RdbmsRangeSplitWrap.splitAndWrap("a'b", "a'z", 1, "id", "'", DataBaseType.PolarDBO));
    }

    @Test
    void rejectsInvalidFetchSizeBeforeConnecting() {
        DataBaseType originalType = OriginalConfPretreatmentUtil.DATABASE_TYPE;
        DataBaseType originalSplitType = SingleTableSplitUtil.DATABASE_TYPE;
        PolarDBOReader.Job reader = new PolarDBOReader.Job();
        reader.setPluginJobConf(Configuration.from("{\"fetchSize\":0}"));
        assertTrue(assertThrows(DataXException.class, reader::init).getMessage().contains("fetchSize"));
        assertSame(originalType, OriginalConfPretreatmentUtil.DATABASE_TYPE);
        assertSame(originalSplitType, SingleTableSplitUtil.DATABASE_TYPE);
        reader.destroy();
    }

    @Test
    void loadsCandidateAndConvertsColumns() throws Exception {
        File descriptorFile = new File("src/main/resources/plugin.json");
        Configuration descriptor = Configuration.from(descriptorFile);
        String version = descriptor.getString("defaultDriverVersion");
        File candidate = new File("target/ext_libs/polardbo-for-cdc-" + version + ".jar.candidate");
        assertTrue(candidate.isFile());
        try (DriverLoaderTestSupport.PluginVersionScope scope = DriverLoaderTestSupport.openPlugin(
                "polardbo", "reader", version, DriverLoaderTestSupport.versions(version, candidate), null);
             URLClassLoader loader = (URLClassLoader) scope.loader()) {
            Class<?> driver = loader.loadClass("com.aliyun.polardb2.Driver");
            assertTrue(driver.getProtectionDomain().getCodeSource().getLocation().getPath()
                    .endsWith("/" + candidate.getName()));
            assertThrows(ClassNotFoundException.class, () -> loader.loadClass("org.postgresql.Driver"));
            assertThrows(ClassNotFoundException.class, () -> loader.loadClass("org.postgis.PGgeometry"));
            assertThrows(ClassNotFoundException.class, () -> loader.loadClass(
                    "com.alibaba.datax.plugin.reader.postgresqlreader.PostgresqlReader"));
            loader.loadClass(PolarDBOReaderTest.class.getName()).getMethod("verifyColumnConversions").invoke(null);
        }
    }

    // Invoked inside the isolated loader so even the driver's PGobject comes from the candidate.
    public static void verifyColumnConversions() throws Exception {
        PolarDBOCommonRdbmsReader.Task task = new PolarDBOCommonRdbmsReader.Task(DataBaseType.PolarDBO, 0, 0);
        ResultSet rows = mock(ResultSet.class);
        ResultSetMetaData meta = mock(ResultSetMetaData.class);
        when(meta.getColumnType(1)).thenReturn(Types.OTHER);
        PGobject object = new PGobject();
        when(rows.getObject(1)).thenReturn(object);
        object.setType("jsonb");
        object.setValue("{\"k\":1}");
        assertEquals(object.getValue(), task.buildCustomTypeColumn(rows, 1, meta).asString());
        for (String type : Arrays.asList("geometry", "geography")) {
            object.setType(type);
            object.setValue("0101000020E6100000000000000000F03F0000000000000040");
            assertEquals("SRID=4326;POINT(1 2)", task.buildCustomTypeColumn(rows, 1, meta).asString());
        }
    }
}
