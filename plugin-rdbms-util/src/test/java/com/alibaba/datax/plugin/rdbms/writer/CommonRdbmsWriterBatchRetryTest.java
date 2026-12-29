package com.alibaba.datax.plugin.rdbms.writer;

import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.apache.commons.lang3.tuple.ImmutableTriple;
import org.junit.Test;

import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 覆盖 CommonRdbmsWriter.Task.doBatchInsert 针对“可恢复连接异常”的有限重连 + 重试（issue #1452）。
 *
 * 用 Mockito 模拟连接与异常，不依赖真实 Oracle：
 *  - writeRetryTimes=0（显式关闭）时行为与原有“回滚 + 逐条写入”回退完全一致；默认 3 开启有限重连重试；
 *  - 开启后，遇到连接断开/读超时（SQLRecoverableException / SQLState 08）关闭失效连接、重连并整批重试；
 *  - 已发起 commit 后结局未知，快速失败，避免重复写入；
 *  - 数据类错误（约束冲突等）不触发重连，仍走逐条回退；
 *  - 重试次数有限，重连后的新连接会发布给后续批次并重新初始化 session。
 */
public class CommonRdbmsWriterBatchRetryTest {

    /** 通过覆写 createNewConnection 注入 mock 连接，避免真实建连。 */
    private static class RetryTestTask extends CommonRdbmsWriter.Task {
        final Deque<Connection> reconnectQueue = new ArrayDeque<Connection>();
        int newConnectionCalls = 0;

        RetryTestTask(DataBaseType type) {
            super(type);
        }

        @Override
        protected Connection createNewConnection() {
            newConnectionCalls++;
            if (reconnectQueue.isEmpty()) {
                throw new IllegalStateException("unexpected reconnect: no mock connection prepared");
            }
            return reconnectQueue.poll();
        }
    }

    private RetryTestTask newTask(int writeRetryTimes) {
        RetryTestTask task = new RetryTestTask(DataBaseType.Oracle);
        task.writeRetryTimes = writeRetryTimes;
        task.writeRetryIntervalMs = 0; // 测试不等待
        task.columnNumber = 1;
        task.columns = Arrays.asList("c1");
        task.writeRecordSql = "insert into t (c1) values (?)";
        task.resultSetMetaData = ImmutableTriple.of(
                Arrays.asList("c1"),
                Arrays.asList(Types.INTEGER),
                Arrays.asList("NUMBER"));
        task.taskPluginCollector = mock(TaskPluginCollector.class);
        return task;
    }

    private Connection connectionWith(PreparedStatement ps) throws SQLException {
        Connection c = mock(Connection.class);
        when(c.prepareStatement(anyString())).thenReturn(ps);
        return c;
    }

    /** 模拟 DBUtil.getColumnMetaData 所需的“select ... where 1=2”元数据查询。 */
    private void stubColumnMetaData(Connection c) throws SQLException {
        Statement stmt = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        ResultSetMetaData rsmd = mock(ResultSetMetaData.class);
        when(c.createStatement()).thenReturn(stmt);
        when(stmt.executeQuery(anyString())).thenReturn(rs);
        when(rs.getMetaData()).thenReturn(rsmd);
        when(rsmd.getColumnCount()).thenReturn(1);
        when(rsmd.getColumnName(1)).thenReturn("c1");
        when(rsmd.getColumnType(1)).thenReturn(Types.INTEGER);
        when(rsmd.getColumnTypeName(1)).thenReturn("NUMBER");
    }

    private Record record(long value) {
        Record r = mock(Record.class);
        when(r.getColumnNumber()).thenReturn(1);
        when(r.getColumn(0)).thenReturn(new LongColumn(value));
        when(r.getMemorySize()).thenReturn(8);
        return r;
    }

    private SQLRecoverableException timeout() {
        return new SQLRecoverableException("IO Error: Connection timed out (Read failed)");
    }

    // 1. 显式关闭重试（writeRetryTimes=0）：仍走原有“回滚 + 逐条写入”回退，不重连。
    @Test
    public void disabledKeepsRollbackAndOneByOneFallback() throws Exception {
        RetryTestTask task = newTask(0);
        PreparedStatement ps = mock(PreparedStatement.class);
        Connection c = connectionWith(ps);
        when(ps.executeBatch()).thenThrow(timeout());

        task.doBatchInsert(c, Arrays.asList(record(1)));

        verify(c).rollback();
        verify(c).setAutoCommit(true); // doOneInsert 逐条回退
        assertEquals(0, task.newConnectionCalls);
    }

    // 2. 显式关闭重试（writeRetryTimes=0）：在失效连接上 rollback 抛异常会直接中断（复现 issue #1452 的原始失败）。
    @Test
    public void disabledRollbackOnDeadConnectionPropagates() throws Exception {
        RetryTestTask task = newTask(0);
        PreparedStatement ps = mock(PreparedStatement.class);
        Connection c = connectionWith(ps);
        when(ps.executeBatch()).thenThrow(timeout());
        doThrow(new SQLRecoverableException("Closed Connection")).when(c).rollback();

        try {
            task.doBatchInsert(c, Arrays.asList(record(1)));
            fail("expected SQLException from rollback on a dead connection");
        } catch (SQLException expected) {
            // 与原有行为一致：回滚失败向上抛出
        }
        assertEquals(0, task.newConnectionCalls);
    }

    // 3. 开启重试：commit 前连接断开 -> 关闭失效连接、重连并整批重试成功，不逐条回退。
    @Test
    public void retryEnabledReconnectsAndRetriesWholeBatch() throws Exception {
        RetryTestTask task = newTask(3);
        PreparedStatement ps1 = mock(PreparedStatement.class);
        Connection c1 = connectionWith(ps1);
        when(ps1.executeBatch()).thenThrow(timeout());

        PreparedStatement ps2 = mock(PreparedStatement.class);
        Connection c2 = connectionWith(ps2);
        when(ps2.executeBatch()).thenReturn(new int[]{1, 1});
        task.reconnectQueue.add(c2);

        List<Record> buffer = Arrays.asList(record(1), record(2));
        task.doBatchInsert(c1, buffer);

        assertEquals(1, task.newConnectionCalls);
        verify(c1).close();                 // 失效连接被关闭（而非在其上 rollback）
        verify(c1, never()).rollback();
        verify(ps2, times(2)).addBatch();   // 整批在新连接上重放
        verify(c2).commit();
        verify(c2, never()).setAutoCommit(true); // 未走逐条回退
        assertSame(c2, task.currentWriteConnection);
    }

    // 4. 重试次数有限：耗尽后不再重连，直接抛出异常（loud failure），不静默丢数据。
    @Test
    public void retryIsBoundedAndFailsAfterExhausted() throws Exception {
        RetryTestTask task = newTask(2);
        PreparedStatement ps1 = mock(PreparedStatement.class);
        Connection c1 = connectionWith(ps1);
        when(ps1.executeBatch()).thenThrow(timeout());
        PreparedStatement ps2 = mock(PreparedStatement.class);
        Connection c2 = connectionWith(ps2);
        when(ps2.executeBatch()).thenThrow(timeout());
        PreparedStatement ps3 = mock(PreparedStatement.class);
        Connection c3 = connectionWith(ps3);
        when(ps3.executeBatch()).thenThrow(timeout());
        task.reconnectQueue.add(c2);
        task.reconnectQueue.add(c3);

        try {
            task.doBatchInsert(c1, Arrays.asList(record(1)));
            fail("expected failure after retry budget exhausted");
        } catch (SQLException expected) {
            // 重试耗尽后抛出，而不是把整批记为脏数据
        }
        assertEquals(2, task.newConnectionCalls); // 恰好等于 writeRetryTimes
    }

    // 5. 开启重试时，已发起 commit 后连接异常：事务结局未知，快速失败，不重连也不逐条重写，避免重复写入。
    @Test
    public void commitFailureWithRetryEnabledFailsFast() throws Exception {
        RetryTestTask task = newTask(3);
        PreparedStatement ps = mock(PreparedStatement.class);
        Connection c = connectionWith(ps);
        when(ps.executeBatch()).thenReturn(new int[]{1});
        doThrow(new SQLRecoverableException("Closed Connection")).when(c).commit();

        try {
            task.doBatchInsert(c, Arrays.asList(record(1)));
            fail("expected fail-fast on ambiguous commit outcome");
        } catch (DataXException expected) {
            assertTrue(expected.getMessage().contains("事务最终状态未知"));
        }
        assertEquals(0, task.newConnectionCalls);
        verify(c, never()).rollback();
    }

    // 6. 关闭重试时，commit 失败仍走原有回退（兼容性）。
    @Test
    public void commitFailureWithRetryDisabledKeepsLegacyFallback() throws Exception {
        RetryTestTask task = newTask(0);
        PreparedStatement ps = mock(PreparedStatement.class);
        Connection c = connectionWith(ps);
        when(ps.executeBatch()).thenReturn(new int[]{1});
        doThrow(new SQLRecoverableException("Closed Connection")).when(c).commit();

        task.doBatchInsert(c, Arrays.asList(record(1)));

        assertEquals(0, task.newConnectionCalls);
        verify(c).rollback();
        verify(c).setAutoCommit(true);
    }

    // 7. 数据类错误（约束冲突）即使开启重试也不重连，仍走逐条回退。
    @Test
    public void nonRecoverableDataErrorStillFallsBackWithoutReconnect() throws Exception {
        RetryTestTask task = newTask(3);
        PreparedStatement ps = mock(PreparedStatement.class);
        Connection c = connectionWith(ps);
        when(ps.executeBatch()).thenThrow(
                new SQLException("ORA-00001: unique constraint violated", "23000", 1));

        task.doBatchInsert(c, Arrays.asList(record(1)));

        assertEquals(0, task.newConnectionCalls);
        verify(c).rollback();
        verify(c).setAutoCommit(true);
    }

    // 8. SQLState 属于 08（connection exception）的普通 SQLException 也判定为可恢复并重连重试。
    @Test
    public void sqlState08IsRecoverableAndRetried() throws Exception {
        RetryTestTask task = newTask(1);
        PreparedStatement ps1 = mock(PreparedStatement.class);
        Connection c1 = connectionWith(ps1);
        when(ps1.executeBatch()).thenThrow(new SQLException("connection lost", "08006", 0));
        PreparedStatement ps2 = mock(PreparedStatement.class);
        Connection c2 = connectionWith(ps2);
        when(ps2.executeBatch()).thenReturn(new int[]{1});
        task.reconnectQueue.add(c2);

        task.doBatchInsert(c1, Arrays.asList(record(1)));

        assertEquals(1, task.newConnectionCalls);
        verify(c2).commit();
    }

    // 9. 被 BatchUpdateException 通过 cause 包装的连接异常可识别并重连重试。
    @Test
    public void wrappedRecoverableCauseIsRetried() throws Exception {
        RetryTestTask task = newTask(1);
        PreparedStatement ps1 = mock(PreparedStatement.class);
        Connection c1 = connectionWith(ps1);
        BatchUpdateException wrapped = new BatchUpdateException(
                "batch failed", null, 0, new int[]{},
                new SQLRecoverableException("Closed Connection"));
        when(ps1.executeBatch()).thenThrow(wrapped);
        PreparedStatement ps2 = mock(PreparedStatement.class);
        Connection c2 = connectionWith(ps2);
        when(ps2.executeBatch()).thenReturn(new int[]{1});
        task.reconnectQueue.add(c2);

        task.doBatchInsert(c1, Arrays.asList(record(1)));

        assertEquals(1, task.newConnectionCalls);
        verify(c2).commit();
    }

    // 10. Oracle 风格：通过 nextException 链传递的连接异常也可识别并重连重试。
    @Test
    public void oracleStyleNextExceptionWrappingIsRetried() throws Exception {
        RetryTestTask task = newTask(1);
        PreparedStatement ps1 = mock(PreparedStatement.class);
        Connection c1 = connectionWith(ps1);
        SQLException outer = new SQLException("batch failed", "99999", 0);
        outer.setNextException(new SQLRecoverableException("Closed Connection"));
        when(ps1.executeBatch()).thenThrow(outer);
        PreparedStatement ps2 = mock(PreparedStatement.class);
        Connection c2 = connectionWith(ps2);
        when(ps2.executeBatch()).thenReturn(new int[]{1});
        task.reconnectQueue.add(c2);

        task.doBatchInsert(c1, Arrays.asList(record(1)));

        assertEquals(1, task.newConnectionCalls);
        verify(c2).commit();
    }

    // 11. 重连后的新连接发布给后续批次：第二批直接用新连接，不再重复重连。
    @Test
    public void reconnectPublishesConnectionForSubsequentBatches() throws Exception {
        RetryTestTask task = newTask(3);
        PreparedStatement ps1 = mock(PreparedStatement.class);
        Connection c1 = connectionWith(ps1);
        when(ps1.executeBatch()).thenThrow(timeout());
        PreparedStatement ps2 = mock(PreparedStatement.class);
        Connection c2 = connectionWith(ps2);
        when(ps2.executeBatch()).thenReturn(new int[]{1});
        task.reconnectQueue.add(c2);

        task.currentWriteConnection = c1;
        task.doBatchInsert(task.currentWriteConnection, Arrays.asList(record(1)));
        assertSame(c2, task.currentWriteConnection);

        task.doBatchInsert(task.currentWriteConnection, Arrays.asList(record(2)));

        assertEquals(1, task.newConnectionCalls); // 仅第一次重连
        verify(ps2, times(2)).executeBatch();     // 两批都在新连接上执行
    }

    // 12. 重连后重新初始化 session（Oracle alter session），与首次建连一致。
    @Test
    public void sessionConfigReappliedAfterReconnect() throws Exception {
        RetryTestTask task = newTask(1);
        task.writerSliceConfig = Configuration.from(
                "{\"session\":[\"alter session set nls_date_format='YYYY-MM-DD'\"]}");
        PreparedStatement ps1 = mock(PreparedStatement.class);
        Connection c1 = connectionWith(ps1);
        when(ps1.executeBatch()).thenThrow(timeout());
        PreparedStatement ps2 = mock(PreparedStatement.class);
        Connection c2 = connectionWith(ps2);
        when(ps2.executeBatch()).thenReturn(new int[]{1});
        Statement sessionStmt = mock(Statement.class);
        when(c2.createStatement()).thenReturn(sessionStmt);
        task.reconnectQueue.add(c2);

        task.doBatchInsert(c1, Arrays.asList(record(1)));

        verify(c2).createStatement();
        verify(sessionStmt).execute("alter session set nls_date_format='YYYY-MM-DD'");
        verify(c2).commit();
    }

    // 13. 配置解析与默认值：缺省 writeRetryTimes=3（开启）、间隔 1000；显式配置生效；显式 0 关闭；负数被收敛为 0。
    @Test
    public void initParsesRetryConfigWithDefaults() {
        String base = "{\"username\":\"u\",\"password\":\"p\","
                + "\"jdbcUrl\":\"jdbc:oracle:thin:@//127.0.0.1:1521/orcl\","
                + "\"table\":\"t\",\"column\":[\"c1\"],"
                + "\"insertOrReplaceTemplate\":\"insert into %s (c1) values (?)\"";

        CommonRdbmsWriter.Task defaults = new CommonRdbmsWriter.Task(DataBaseType.Oracle);
        defaults.init(Configuration.from(base + "}"));
        assertEquals(Constant.DEFAULT_WRITE_RETRY_TIMES, defaults.writeRetryTimes);
        assertEquals(Constant.DEFAULT_WRITE_RETRY_INTERVAL_MS, defaults.writeRetryIntervalMs);
        assertEquals(3, defaults.writeRetryTimes);

        CommonRdbmsWriter.Task configured = new CommonRdbmsWriter.Task(DataBaseType.Oracle);
        configured.init(Configuration.from(base + ",\"writeRetryTimes\":5,\"writeRetryIntervalMs\":250}"));
        assertEquals(5, configured.writeRetryTimes);
        assertEquals(250L, configured.writeRetryIntervalMs);

        CommonRdbmsWriter.Task disabled = new CommonRdbmsWriter.Task(DataBaseType.Oracle);
        disabled.init(Configuration.from(base + ",\"writeRetryTimes\":0}"));
        assertEquals(0, disabled.writeRetryTimes);

        CommonRdbmsWriter.Task negative = new CommonRdbmsWriter.Task(DataBaseType.Oracle);
        negative.init(Configuration.from(base + ",\"writeRetryTimes\":-3,\"writeRetryIntervalMs\":-1}"));
        assertEquals(0, negative.writeRetryTimes);
        assertEquals(0L, negative.writeRetryIntervalMs);
    }

    // 14. 分类器直测：连接类异常判为可恢复，数据/语法类异常判为不可恢复。
    @Test
    public void recoverableErrorClassification() {
        RetryTestTask task = newTask(1);

        assertTrue(task.isRecoverableConnectionError(new SQLRecoverableException("io")));
        assertTrue(task.isRecoverableConnectionError(new SQLTransientConnectionException("transient")));
        assertTrue(task.isRecoverableConnectionError(new SQLException("conn", "08006", 0)));

        assertFalse(task.isRecoverableConnectionError(new SQLException("ORA-00001", "23000", 1)));
        assertFalse(task.isRecoverableConnectionError(new SQLException("syntax", "42000", 900)));
        assertFalse(task.isRecoverableConnectionError(new SQLException("no sqlstate")));

        BatchUpdateException causeWrapped = new BatchUpdateException(
                "batch", null, 0, new int[]{}, new SQLRecoverableException("closed"));
        assertTrue(task.isRecoverableConnectionError(causeWrapped));

        SQLException nextWrapped = new SQLException("batch", "99999", 0);
        nextWrapped.setNextException(new SQLRecoverableException("closed"));
        assertTrue(task.isRecoverableConnectionError(nextWrapped));

        assertTrue(task.isRecoverableConnectionError(
                new SQLNonTransientConnectionException("Communications link failure")));
        assertFalse(task.isRecoverableConnectionError(null));
        SQLException cycle = new SQLException("cycle");
        cycle.setNextException(cycle);
        assertFalse(task.isRecoverableConnectionError(cycle));
    }

    // 15. 驱动把连接断开掩盖成普通 SQLException（如 MySQL 5.1 旧驱动的 S1009 "statement closed"，
    //     异常链上无连接类信号）：连接已关闭即判定为连接级失败，仍重连重试。
    @Test
    public void closedConnectionWithMaskedErrorIsRetried() throws Exception {
        RetryTestTask task = newTask(1);
        PreparedStatement ps1 = mock(PreparedStatement.class);
        Connection c1 = connectionWith(ps1);
        when(c1.isClosed()).thenReturn(true);
        when(ps1.executeBatch()).thenThrow(
                new SQLException("No operations allowed after statement closed.", "S1009", 0));
        PreparedStatement ps2 = mock(PreparedStatement.class);
        Connection c2 = connectionWith(ps2);
        when(ps2.executeBatch()).thenReturn(new int[]{1});
        task.reconnectQueue.add(c2);

        task.doBatchInsert(c1, Arrays.asList(record(1)));

        assertEquals(1, task.newConnectionCalls);
        verify(c1, never()).rollback();
        verify(c2).commit();
    }

    // 16. 连接已关闭且异常发生在 commit 阶段：结局未知，同样快速失败，不重试不逐条重写。
    @Test
    public void closedConnectionCommitFailureFailsFast() throws Exception {
        RetryTestTask task = newTask(3);
        PreparedStatement ps = mock(PreparedStatement.class);
        Connection c = connectionWith(ps);
        when(c.isClosed()).thenReturn(true);
        when(ps.executeBatch()).thenReturn(new int[]{1});
        doThrow(new SQLException("No operations allowed after connection closed.", "S1009", 0))
                .when(c).commit();

        try {
            task.doBatchInsert(c, Arrays.asList(record(1)));
            fail("expected loud failure for ambiguous commit outcome");
        } catch (DataXException expected) {
            assertTrue(expected.getMessage().contains("事务最终状态未知"));
        }
        assertEquals(0, task.newConnectionCalls);
        verify(ps, never()).execute();
    }

    // 17. 显式关闭重试（writeRetryTimes=0）时，即使连接已关闭也保持原有回退（向后兼容）。
    @Test
    public void closedConnectionWithRetryDisabledKeepsLegacy() throws Exception {
        RetryTestTask task = newTask(0);
        PreparedStatement ps = mock(PreparedStatement.class);
        Connection c = connectionWith(ps);
        when(c.isClosed()).thenReturn(true);
        when(ps.executeBatch()).thenThrow(
                new SQLException("No operations allowed after statement closed.", "S1009", 0));

        task.doBatchInsert(c, Arrays.asList(record(1)));

        assertEquals(0, task.newConnectionCalls);
        verify(c).rollback();
        verify(c).setAutoCommit(true);
    }

    @Test
    public void closesReplacementWhenSessionSetupFails() throws Exception {
        RetryTestTask task = newTask(1);
        task.batchSize = 1;
        task.table = "t";
        task.writerSliceConfig = Configuration.newDefault();
        task.writerSliceConfig.set("session", Arrays.asList("alter session set time_zone = 'UTC'"));
        PreparedStatement ps = mock(PreparedStatement.class);
        Connection original = connectionWith(ps);
        stubColumnMetaData(original);
        when(ps.executeBatch()).thenThrow(timeout());
        Connection replacement = mock(Connection.class);
        when(replacement.createStatement()).thenThrow(new SQLException("cannot set session"));
        task.reconnectQueue.add(replacement);
        RecordReceiver receiver = mock(RecordReceiver.class);
        Record row = record(1);
        when(receiver.getFromReader()).thenReturn(row, null);

        try {
            task.startWriteWithConnection(receiver, task.taskPluginCollector, original);
            fail("expected session failure on reconnect");
        } catch (DataXException expected) {
            assertEquals(DBUtilErrorCode.SET_SESSION_ERROR, expected.getErrorCode());
        }
        verify(replacement).close();
        verify(original).close();
    }

    // 18. 完整写入流程：中途批次连接断开 -> 重连后后续批次复用新连接，收尾关闭的是新连接。
    @Test
    public void startWriteWithConnectionReconnectsAndClosesNewConnection() throws Exception {
        RetryTestTask task = newTask(3);
        task.batchSize = 1;
        task.table = "t";

        PreparedStatement ps1 = mock(PreparedStatement.class);
        Connection c1 = connectionWith(ps1);
        stubColumnMetaData(c1);
        when(ps1.executeBatch()).thenThrow(timeout());

        PreparedStatement ps2a = mock(PreparedStatement.class);
        PreparedStatement ps2b = mock(PreparedStatement.class);
        Connection c2 = mock(Connection.class);
        when(c2.prepareStatement(anyString())).thenReturn(ps2a, ps2b);
        when(ps2a.executeBatch()).thenReturn(new int[]{1});
        when(ps2b.executeBatch()).thenReturn(new int[]{1});
        task.reconnectQueue.add(c2);

        RecordReceiver receiver = mock(RecordReceiver.class);
        Record r1 = record(1);
        Record r2 = record(2);
        when(receiver.getFromReader()).thenReturn(r1, r2, null);

        task.startWriteWithConnection(receiver, task.taskPluginCollector, c1);

        assertEquals(1, task.newConnectionCalls);
        verify(c1).close();
        verify(c1, never()).rollback();
        verify(c2, times(2)).commit();
        verify(c2).close(); // 收尾关闭的是重连后的新连接，无泄漏
        assertSame(c2, task.currentWriteConnection);
    }

    // 19. 显式关闭重试（writeRetryTimes=0）时经完整入口复现 issue #1452：失效连接上 rollback 抛 Closed Connection，
    //     任务失败（保持修复前行为，证明关闭开关可回退）。
    @Test
    public void startWriteWithConnectionDisabledReproducesIssue1452() throws Exception {
        RetryTestTask task = newTask(0);
        task.batchSize = 1;
        task.table = "t";
        PreparedStatement ps1 = mock(PreparedStatement.class);
        Connection c1 = connectionWith(ps1);
        stubColumnMetaData(c1);
        when(ps1.executeBatch()).thenThrow(timeout());
        doThrow(new SQLRecoverableException("Closed Connection")).when(c1).rollback();
        RecordReceiver receiver = mock(RecordReceiver.class);
        Record r1 = record(1);
        when(receiver.getFromReader()).thenReturn(r1, null);

        try {
            task.startWriteWithConnection(receiver, task.taskPluginCollector, c1);
            fail("expected DataXException as in issue #1452");
        } catch (DataXException expected) {
            assertTrue(String.valueOf(expected.getCause()).contains("Closed Connection"));
        }
        assertEquals(0, task.newConnectionCalls);
        verify(c1).close();
    }

    // 20. 默认配置（不带 writeRetryTimes）即开启重连重试：连接级失败后自动重连并整批重试成功。
    @Test
    public void defaultConfigEnablesReconnectRetry() throws Exception {
        RetryTestTask task = new RetryTestTask(DataBaseType.Oracle);
        task.init(Configuration.from("{\"username\":\"u\",\"password\":\"p\","
                + "\"jdbcUrl\":\"jdbc:oracle:thin:@//127.0.0.1:1521/orcl\","
                + "\"table\":\"t\",\"column\":[\"c1\"],"
                + "\"insertOrReplaceTemplate\":\"insert into %s (c1) values (?)\"}"));
        assertEquals(3, task.writeRetryTimes);
        task.resultSetMetaData = ImmutableTriple.of(
                Arrays.asList("c1"), Arrays.asList(Types.INTEGER), Arrays.asList("NUMBER"));
        task.taskPluginCollector = mock(TaskPluginCollector.class);
        task.writeRetryIntervalMs = 0; // 测试不等待

        PreparedStatement ps1 = mock(PreparedStatement.class);
        Connection c1 = connectionWith(ps1);
        when(ps1.executeBatch()).thenThrow(timeout());
        PreparedStatement ps2 = mock(PreparedStatement.class);
        Connection c2 = connectionWith(ps2);
        when(ps2.executeBatch()).thenReturn(new int[]{1});
        task.reconnectQueue.add(c2);

        task.doBatchInsert(c1, Arrays.asList(record(1)));

        assertEquals(1, task.newConnectionCalls);
        verify(c1).close();
        verify(c1, never()).rollback();
        verify(c2).commit();
    }
}
