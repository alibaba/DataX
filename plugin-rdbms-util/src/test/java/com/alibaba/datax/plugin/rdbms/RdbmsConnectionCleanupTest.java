package com.alibaba.datax.plugin.rdbms;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.statistics.PerfTrace;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.alibaba.datax.plugin.rdbms.writer.util.OriginalConfPretreatmentUtil;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Properties;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class RdbmsConnectionCleanupTest {
    private static final String URL = "jdbc:tracked:sqlite::memory:";
    private static final String BAD_SQL = "select * from missing_table";
    private final Configuration config = Configuration.newDefault();
    private final DataBaseType previousType = OriginalConfPretreatmentUtil.DATABASE_TYPE;
    private final int previousTimeout = DriverManager.getLoginTimeout();
    private Connection opened;

    // 独立 URL 只拦截本测试的建连，SQL 和 isClosed 都由真实 SQLite 驱动执行。
    private final org.sqlite.JDBC driver = new org.sqlite.JDBC() {
        @Override
        public Connection connect(String url, Properties info) throws SQLException {
            if (!URL.equals(url)) {
                return null;
            }
            opened = super.connect("jdbc:sqlite::memory:", info);
            return opened;
        }
    };

    @Before
    public void setUp() throws SQLException {
        DriverManager.registerDriver(driver);
        config.set("jdbcUrl", URL);
        config.set("username", "");
        config.set("password", "");
        config.set("tableNumber", 2);
        config.set("table", "target");
        config.set("column", Collections.singletonList("id"));
        config.set("insertOrReplaceTemplate", "INSERT INTO %s (id) VALUES (?)");
    }

    @After
    public void tearDown() throws SQLException {
        OriginalConfPretreatmentUtil.DATABASE_TYPE = previousType;
        DriverManager.setLoginTimeout(previousTimeout);
        DriverManager.deregisterDriver(driver);
        if (opened != null) {
            opened.close();
        }
    }

    private void checkFailure(DBUtilErrorCode code, Runnable action) throws SQLException {
        DataXException error = assertThrows(DataXException.class, action::run);
        assertEquals(code, error.getErrorCode());
        assertNotNull(opened);
        assertTrue("connection still open after " + code, opened.isClosed());
    }

    private CommonRdbmsWriter.Task writer() {
        CommonRdbmsWriter.Task task = new CommonRdbmsWriter.Task(DataBaseType.SQLite);
        task.init(config);
        return task;
    }

    private void checkReaderFailure(DBUtilErrorCode code) throws SQLException {
        PerfTrace.getInstance(false, 1L, 0, false);
        CommonRdbmsReader.Task reader = new CommonRdbmsReader.Task(DataBaseType.SQLite);
        reader.init(config);
        checkFailure(code, () -> reader.startRead(config, null, null, 16));
    }

    @Test
    public void readerSessionFailureKeepsOriginalError() throws SQLException {
        config.set("session", Arrays.asList("PRAGMA foreign_keys=ON", BAD_SQL));
        config.set("querySql", "select 1");
        checkReaderFailure(DBUtilErrorCode.SET_SESSION_ERROR);
    }

    @Test
    public void readerQueryFailureAfterSessionSetup() throws SQLException {
        config.set("session", Collections.singletonList("PRAGMA foreign_keys=ON"));
        config.set("querySql", BAD_SQL);
        checkReaderFailure(DBUtilErrorCode.SQL_EXECUTE_FAIL);
    }

    @Test
    public void writerPrepareSessionFailure() throws SQLException {
        config.set("session", Collections.singletonList(BAD_SQL));
        checkFailure(DBUtilErrorCode.SET_SESSION_ERROR, () -> writer().prepare(config));
    }

    @Test
    public void writerStartSessionFailure() throws SQLException {
        config.set("session", Collections.singletonList(BAD_SQL));
        checkFailure(DBUtilErrorCode.SET_SESSION_ERROR, () -> writer().startWrite(null, config, null));
    }

    @Test
    public void writerMetadataFailure() throws SQLException {
        checkFailure(DBUtilErrorCode.GET_COLUMN_INFO_FAILED, () -> writer().startWrite(null, config, null));
    }

    @Test
    public void taskPreSqlFailure() throws SQLException {
        config.set("preSql", Collections.singletonList(BAD_SQL));
        checkFailure(DBUtilErrorCode.SQL_EXECUTE_FAIL, () -> writer().prepare(config));
    }

    @Test
    public void taskPostSqlFailure() throws SQLException {
        config.set("postSql", Collections.singletonList(BAD_SQL));
        checkFailure(DBUtilErrorCode.SQL_EXECUTE_FAIL, () -> writer().post(config));
    }

    @Test
    public void jobPreSqlFailure() throws SQLException {
        config.set("tableNumber", 1);
        config.set("connection", Collections.singletonList(
                "{\"jdbcUrl\":\"" + URL + "\",\"table\":[\"target\"]}"));
        config.set("preSql", Collections.singletonList(BAD_SQL));
        CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(DataBaseType.SQLite);
        checkFailure(DBUtilErrorCode.SQL_EXECUTE_FAIL, () -> job.prepare(config));
    }

    @Test
    public void jobPostSqlFailure() throws SQLException {
        config.set("tableNumber", 1);
        config.set("postSql", Collections.singletonList(BAD_SQL));
        CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(DataBaseType.SQLite);
        checkFailure(DBUtilErrorCode.SQL_EXECUTE_FAIL, () -> job.post(config));
    }
}
