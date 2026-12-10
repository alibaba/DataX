package com.alibaba.datax.plugin.writer.polardbowriter;

import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.DriverLoaderTestSupport;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.util.OriginalConfPretreatmentUtil;
import com.aliyun.polardb2.util.PGobject;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.File;
import java.net.URLClassLoader;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public class PolarDBOWriterTest {
    @Test
    void loadsCandidateAndConvertsColumns() throws Exception {
        File descriptorFile = new File("src/main/resources/plugin.json");
        Configuration descriptor = Configuration.from(descriptorFile);
        String version = descriptor.getString("defaultDriverVersion");
        File candidate = new File("target/ext_libs/polardbo-for-cdc-" + version + ".jar.candidate");
        assertTrue(candidate.isFile());
        try (DriverLoaderTestSupport.PluginVersionScope scope = DriverLoaderTestSupport.openPlugin(
                "polardbo", "writer", version, DriverLoaderTestSupport.versions(version, candidate), version);
             URLClassLoader loader = (URLClassLoader) scope.loader()) {
            Class<?> driver = loader.loadClass("com.aliyun.polardb2.Driver");
            assertTrue(driver.getProtectionDomain().getCodeSource().getLocation().getPath()
                    .endsWith("/" + candidate.getName()));
            assertThrows(ClassNotFoundException.class, () -> loader.loadClass("org.postgresql.Driver"));
            assertThrows(ClassNotFoundException.class, () -> loader.loadClass("org.postgis.PGgeometry"));
            assertThrows(ClassNotFoundException.class, () -> loader.loadClass(
                    "com.alibaba.datax.plugin.writer.postgresqlwriter.PostgresqlWriter"));
            loader.loadClass(PolarDBOWriterTest.class.getName()).getMethod("verifyColumnConversions").invoke(null);
        }
    }

    public static void verifyColumnConversions() throws Exception {
        PolarDBOCommonWriter.Task task = new PolarDBOCommonWriter.Task(Configuration.newDefault());
        PreparedStatement ps = mock(PreparedStatement.class);
        String point = "SRID=4326;POINT(1 2)";
        task.fillCustomTypeColumn(ps, 0, Types.OTHER, "geometry", new StringColumn(point));
        ArgumentCaptor<PGobject> bound = ArgumentCaptor.forClass(PGobject.class);
        verify(ps).setObject(eq(1), bound.capture());
        assertEquals("geometry", bound.getValue().getType());
        assertEquals(point, bound.getValue().getValue());
        task.fillCustomTypeColumn(ps, 1, Types.OTHER, "geography", new StringColumn(point));
        verify(ps).setString(2, point);
        task.fillCustomTypeColumn(ps, 1, Types.OTHER, "geography", new StringColumn("   "));
        verify(ps).setString(2, null);
        task.fillCustomTypeColumn(ps, 2, Types.OTHER, "jsonb", new StringColumn("  "));
        verify(ps).setNull(3, Types.OTHER);
        assertThrows(DataXException.class, () -> task.fillCustomTypeColumn(
                ps, 0, Types.OTHER, "int4range", new StringColumn("[1,3)")));
    }

    @Test
    void rejectsMissingArrayElementTypeBeforeBinding() throws Exception {
        PolarDBOCommonWriter.Task task = new PolarDBOCommonWriter.Task(Configuration.newDefault());
        PreparedStatement ps = mock(PreparedStatement.class);
        for (String type : Arrays.asList(null, "", "  ", "_")) {
            SQLException e = assertThrows(SQLException.class, () ->
                    task.fillCustomTypeColumn(ps, 0, Types.ARRAY, type, new StringColumn("[]")));
            assertTrue(e.getMessage().contains("元素类型"));
        }
        verifyNoInteractions(ps);
        task.fillCustomTypeColumn(ps, 0, Types.ARRAY, null, new StringColumn(null));
        verify(ps).setNull(1, Types.ARRAY);
    }

    @Test
    void rejectsNullUpsertColumnBeforeConnecting() {
        DataBaseType originalType = OriginalConfPretreatmentUtil.DATABASE_TYPE;
        PolarDBOWriter.Job writer = new PolarDBOWriter.Job();
        writer.setPluginJobConf(Configuration.from("{\"writeMode\":\"upsert\",\"column\":[\"id\",null],"
                + "\"uniqueIndexColumn\":[\"id\"]}"));
        DataXException error = assertThrows(DataXException.class, writer::init);
        assertEquals(DBUtilErrorCode.ILLEGAL_VALUE, error.getErrorCode());
        assertTrue(error.getMessage().contains("column"));
        assertSame(originalType, OriginalConfPretreatmentUtil.DATABASE_TYPE);
        writer.destroy();
    }

    @Test
    void rejectsInvalidWriteOptionsBeforeConnecting() {
        PolarDBOWriter.Job writer = new PolarDBOWriter.Job();
        writer.setPluginJobConf(Configuration.from("{\"writeMode\":\"replace\"}"));
        assertTrue(assertThrows(DataXException.class, writer::init).getMessage().contains("writeMode"));
        writer.setPluginJobConf(Configuration.from("{\"writeMode\":\"upsert\",\"column\":[\"id\"]}"));
        assertTrue(assertThrows(DataXException.class, writer::init).getMessage().contains("uniqueIndexColumn"));
    }

    @Test
    void validatesAllUrlsBeforeOpeningAnyConnection() {
        Configuration config = Configuration.from("{\"writeMode\":\"upsert\",\"column\":[\"id\"],"
                + "\"uniqueIndexColumn\":[\"id\"],\"connection\":["
                + "{\"username\":\"u1\",\"password\":\"p1\",\"jdbcUrl\":\"invalid\"},"
                + "{\"username\":\"u2\",\"password\":\"p2\",\"jdbcUrl\":\"  \"}]}");
        PolarDBOWriter.Job job = new PolarDBOWriter.Job();
        job.setPluginJobConf(config);
        DataXException error = assertThrows(DataXException.class, job::init);
        assertEquals(DBUtilErrorCode.REQUIRED_VALUE, error.getErrorCode());
        assertTrue(error.getMessage().contains("jdbcUrl"));
    }
}
