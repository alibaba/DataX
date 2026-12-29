package com.alibaba.datax.plugin.rdbms.util;

import com.alibaba.datax.common.exception.DataXException;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static com.alibaba.datax.plugin.rdbms.util.DataBaseType.RDBMS;
import static org.junit.Assert.*;
import static org.mockito.Matchers.any;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DBUtilConcurrentConnectTest {

    private static final String SLOW = "jdbc:datax-test:slow";
    private static final String FAST = "jdbc:datax-test:fast";
    private final CountDownLatch connecting = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final Driver driver = mock(Driver.class);
    private final Connection slow = mock(Connection.class);
    private final Connection fast = mock(Connection.class);
    private int previousTimeout;

    @Before
    public void setUp() throws SQLException {
        previousTimeout = DriverManager.getLoginTimeout();
        when(driver.connect(eq(SLOW), any(Properties.class))).thenAnswer(invocation -> {
            Properties properties = (Properties) invocation.getArguments()[1];
            connecting.countDown();
            assertTrue(release.await(30, TimeUnit.SECONDS));
            assertEquals("first", properties.getProperty("user"));
            return slow;
        });
        when(driver.connect(eq(FAST), any(Properties.class))).thenAnswer(invocation -> {
            Properties properties = (Properties) invocation.getArguments()[1];
            assertEquals("second", properties.getProperty("user"));
            assertEquals(Constant.TIMEOUT_SECONDS, DriverManager.getLoginTimeout());
            return fast;
        });
        DriverManager.registerDriver(driver);
    }

    @After
    public void tearDown() throws SQLException {
        DriverManager.deregisterDriver(driver);
        DriverManager.setLoginTimeout(previousTimeout);
    }

    @Test
    public void independentConnectionsCanOpenWhileAnotherDriverCallIsBlocked() throws Exception {
        assertIndependent(
                () -> DBUtil.getConnection(RDBMS, SLOW, "first", ""),
                () -> DBUtil.getConnectionWithoutRetry(RDBMS, FAST, "second", ""),
                slow, fast);
    }

    @Test
    public void connectionChecksCanRunConcurrentlyAndCloseTheirConnections() throws Exception {
        assertIndependent(
                () -> DBUtil.testConnWithoutRetry(RDBMS, SLOW, "first", "", false),
                () -> DBUtil.testConnWithoutRetry(RDBMS, FAST, "second", "", false),
                true, true);
        verify(slow).close();
        verify(fast).close();
    }

    @Test
    public void failedConnectionStillReportsTheDriverError() throws SQLException {
        String url = "jdbc:datax-test:failure";
        when(driver.connect(eq(url), any(Properties.class))).thenThrow(new SQLException("offline"));
        try {
            DBUtil.getConnectionWithoutRetry(RDBMS, url, "reader", "");
            fail("Expected a connection error");
        } catch (DataXException e) {
            assertEquals(DBUtilErrorCode.CONN_DB_ERROR, e.getErrorCode());
            assertTrue(e.getMessage().contains("offline"));
        }
    }

    private <T> void assertIndependent(Callable<T> first, Callable<T> second,
                                       T firstResult, T secondResult) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<T> blocked = pool.submit(first);
            assertTrue("First call did not reach the driver", connecting.await(5, TimeUnit.SECONDS));
            // The second call must finish before the first is allowed to return.
            assertEquals(secondResult, pool.submit(second).get(5, TimeUnit.SECONDS));
            release.countDown();
            assertEquals(firstResult, blocked.get(5, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            pool.shutdown();
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                pool.shutdownNow();
            }
        }
    }
}
