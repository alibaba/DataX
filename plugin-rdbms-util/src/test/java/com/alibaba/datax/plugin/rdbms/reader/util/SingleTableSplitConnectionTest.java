package com.alibaba.datax.plugin.rdbms.reader.util;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.Constant;
import com.alibaba.datax.plugin.rdbms.reader.Key;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.InOrder;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.Properties;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Matchers.any;
import static org.mockito.Matchers.anyString;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.*;

public class SingleTableSplitConnectionTest {

    private static final String URL = "jdbc:datax-split:test";
    private final Driver driver = mock(Driver.class);
    private final Connection connection = mock(Connection.class);
    private final Statement statement = mock(Statement.class);
    private final ResultSet rows = mock(ResultSet.class);
    private final Configuration config = Configuration.newDefault();
    private DataBaseType previousType;
    private int previousTimeout;

    @Before
    public void setUp() throws SQLException {
        previousType = SingleTableSplitUtil.DATABASE_TYPE;
        previousTimeout = DriverManager.getLoginTimeout();
        // Use the test-scoped driver class. Only our driver accepts this URL.
        SingleTableSplitUtil.DATABASE_TYPE = DataBaseType.MySql;
        when(driver.connect(eq(URL), any(Properties.class))).thenReturn(connection);
        DriverManager.registerDriver(driver);
        when(connection.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY))
                .thenReturn(statement);
        when(statement.executeQuery(anyString())).thenReturn(rows);
        ResultSetMetaData metadata = mock(ResultSetMetaData.class);
        when(rows.getMetaData()).thenReturn(metadata);
        when(metadata.getColumnType(1)).thenReturn(Types.INTEGER);
        when(metadata.getColumnType(2)).thenReturn(Types.INTEGER);
        when(rows.next()).thenReturn(true, false);
        when(rows.getString(1)).thenReturn("1");
        when(rows.getString(2)).thenReturn("9");
        config.set(Key.JDBC_URL, URL);
        config.set(Key.USERNAME, "reader");
        config.set(Key.PASSWORD, "");
        config.set(Key.TABLE, "orders");
        config.set(Key.COLUMN, "*");
        config.set(Key.SPLIT_PK, "id");
        config.set(Constant.FETCH_SIZE, 32);
    }

    @After
    public void tearDown() throws SQLException {
        SingleTableSplitUtil.DATABASE_TYPE = previousType;
        DriverManager.setLoginTimeout(previousTimeout);
        DriverManager.deregisterDriver(driver);
        DBUtil.releaseRsExecutor();
    }

    @Test
    public void closesOwnedConnectionAfterRangeQuery() throws SQLException {
        assertFalse(SingleTableSplitUtil.splitSingleTable(config, 2).isEmpty());
        verifyClosedInOrder();
    }

    @Test
    public void closesOwnedConnectionWhenRangeQueryFails() throws SQLException {
        assertQueryFailureClosesConnection(false);
    }

    @Test
    public void closesOwnedConnectionWhenMetadataFails() throws SQLException {
        when(rows.getMetaData()).thenThrow(new SQLException("metadata unavailable"));
        try {
            SingleTableSplitUtil.splitSingleTable(config, 2);
            fail("Expected a split failure");
        } catch (DataXException expected) {
            assertTrue(expected.getCause() instanceof SQLException);
        }
        verifyClosedInOrder();
    }

    @Test
    public void closesOwnedConnectionAfterOracleSampling() throws SQLException {
        when(rows.getObject(1)).thenReturn(1);
        assertTrue(SingleTableSplitUtil.genSplitSqlForOracle("id", "orders", null, config, 2).isEmpty());
        verifyClosedInOrder();
    }

    @Test
    public void closesOwnedConnectionWhenOracleSamplingFails() throws SQLException {
        assertQueryFailureClosesConnection(true);
    }

    @Test
    public void leavesPrecheckConnectionWithCaller() throws SQLException {
        SingleTableSplitUtil.precheckSplitPk(connection, "select min(id), max(id) from orders",
                32, "orders", "reader");
        verify(rows).close();
        verify(connection, never()).close();
    }

    @Test
    public void leavesPrecheckConnectionWithCallerWhenMetadataFails() throws SQLException {
        SQLException failure = new SQLException("metadata unavailable");
        when(rows.getMetaData()).thenThrow(failure);
        try {
            SingleTableSplitUtil.precheckSplitPk(connection, "select min(id), max(id) from orders",
                    32, "orders", "reader");
            fail("Expected a precheck failure");
        } catch (DataXException expected) {
            assertSame(failure, expected.getCause());
        }
        verify(rows).close();
        verify(connection, never()).close();
    }

    private void assertQueryFailureClosesConnection(boolean sample) throws SQLException {
        SQLException failure = new SQLException("split query failed");
        when(statement.executeQuery(anyString())).thenThrow(failure);
        doThrow(new SQLException("close failed")).when(connection).close();
        try {
            if (sample) {
                SingleTableSplitUtil.genSplitSqlForOracle("id", "orders", null, config, 2);
            } else {
                SingleTableSplitUtil.splitSingleTable(config, 2);
            }
            fail("Expected a query failure");
        } catch (DataXException expected) {
            assertSame(failure, expected.getCause());
        }
        verify(connection).close();
    }

    private void verifyClosedInOrder() throws SQLException {
        InOrder order = inOrder(rows, connection);
        order.verify(rows).close();
        order.verify(connection).close();
    }
}
