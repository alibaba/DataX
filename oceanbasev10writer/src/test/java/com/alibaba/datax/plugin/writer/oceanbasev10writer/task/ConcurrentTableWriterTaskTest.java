package com.alibaba.datax.plugin.writer.oceanbasev10writer.task;

import com.alibaba.datax.common.constant.PluginType;
import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.BytesColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.job.scheduler.processinner.StandAloneScheduler;
import com.alibaba.datax.core.statistics.communication.Communication;
import com.alibaba.datax.core.statistics.communication.CommunicationTool;
import com.alibaba.datax.core.statistics.container.communicator.AbstractContainerCommunicator;
import com.alibaba.datax.core.statistics.plugin.task.HttpPluginCollector;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import com.alibaba.datax.core.util.FrameworkErrorCode;
import com.alibaba.datax.dataxservice.face.domain.enums.State;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.writer.oceanbasev10writer.Config;
import com.alibaba.datax.plugin.writer.oceanbasev10writer.common.Table;
import com.alibaba.datax.plugin.writer.oceanbasev10writer.common.TableCache;
import com.alibaba.datax.plugin.writer.oceanbasev10writer.directPath.DirectPathConnection;
import com.alibaba.datax.plugin.writer.oceanbasev10writer.directPath.DirectPathPreparedStatement;
import com.alibaba.datax.plugin.writer.oceanbasev10writer.ext.DirectPathConnHolder;
import com.alibaba.datax.plugin.writer.oceanbasev10writer.ext.ObClientConnHolder;
import com.alibaba.datax.plugin.writer.oceanbasev10writer.ext.ServerConnectInfo;
import com.alibaba.datax.plugin.writer.oceanbasev10writer.util.ObWriterUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.springframework.test.util.ReflectionTestUtils;

import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ConcurrentTableWriterTaskTest {
    private static final String INSERT_SQL = "insert into t values (?)";
    private final Configuration config = Configuration.newDefault();
    private final ConcurrentTableWriterTask task = spy(new ConcurrentTableWriterTask(DataBaseType.OceanBase));
    private final List<Record> batch = Collections.singletonList(mock(Record.class));
    private final ObClientConnHolder monitor = mock(ObClientConnHolder.class);
    private final Connection connection = mock(Connection.class);
    private final ExecutorService producer = Executors.newSingleThreadExecutor();
    private ConcurrentTableWriterTask.ConcurrentTableWriter writer;

    @BeforeEach
    void prepareWriter() {
        config.set(Config.WRITER_THREAD_COUNT, 1);
        config.set(Config.FAIL_TRY_COUNT, 0); // Exercise the single-row fallback directly.
        ServerConnectInfo info = new ServerConnectInfo("jdbc:oceanbase://localhost:2881/test", "test", "", config);
        writer = task.new ConcurrentTableWriter(config, info, INSERT_SQL);
        ReflectionTestUtils.setField(task, "concurrentWriter", writer);
        ReflectionTestUtils.setField(task, "connHolder", monitor);
        ReflectionTestUtils.setField(task, "lastCheckMemstoreTime", System.currentTimeMillis());
        when(monitor.getConn()).thenReturn(connection);
    }

    private void startJdbcWorker() {
        try (MockedConstruction<ObClientConnHolder> ignored = mockConstruction(ObClientConnHolder.class,
                (holder, context) -> {
                    when(holder.getConn()).thenReturn(connection);
                    when(holder.reconnect()).thenReturn(connection);
                })) {
            writer.start();
        }
    }

    @AfterEach
    void stopWorker() {
        writer.destory();
        producer.shutdownNow();
    }

    @Test
    void mysqlModeBindsBooleanBitValuesWithoutStringConversion() throws SQLException {
        PreparedStatement statement = mock(PreparedStatement.class);
        task.fillPreparedStatementColumnType(statement, 0, Types.BIT, "BIT", new BoolColumn(true));
        task.fillPreparedStatementColumnType(statement, 1, Types.BIT, "BIT", new BoolColumn(false));
        task.fillPreparedStatementColumnType(statement, 2, Types.BIT, "BIT", new BoolColumn());

        verify(statement).setBoolean(1, true);
        verify(statement).setBoolean(2, false);
        verify(statement).setNull(3, Types.BIT);
        verifyNoMoreInteractions(statement);
    }

    @Test
    void preservesOtherBitBindings() throws SQLException {
        PreparedStatement statement = mock(PreparedStatement.class);
        byte[] bits = {(byte) 0xa5};
        task.fillPreparedStatementColumnType(statement, 0, Types.VARBINARY, "BIT", new BytesColumn(bits));
        task.fillPreparedStatementColumnType(statement, 1, Types.BIT, "BIT", new StringColumn("1"));
        ReflectionTestUtils.setField(task, "isOracleCompatibleMode", true);
        task.fillPreparedStatementColumnType(statement, 2, Types.BIT, "BIT", new BoolColumn(true));

        verify(statement).setBytes(1, bits);
        verify(statement).setString(2, "1");
        verify(statement).setString(3, "true");
        verifyNoMoreInteractions(statement);
    }

    @Test
    void failedLastBatchWakesWriterAndPreservesCause() throws Exception {
        startJdbcWorker();
        RuntimeException failure = new IndexOutOfBoundsException("column index 5");
        CountDownLatch waitingForWorkers = new CountDownLatch(1);
        doAnswer(call -> {
            call.callRealMethod();
            waitingForWorkers.countDown();
            return null;
        }).when(task).setPutAllTaskInQueue();
        doAnswer(call -> {
            assertTrue(waitingForWorkers.await(5, TimeUnit.SECONDS));
            throw failure;
        }).when(task).doOneInsert(connection, batch);

        writer.addBatchRecords(batch);
        assertWorkerFailure(producer.submit(task::waitTaskFinish), failure);
        assertEquals(0, writer.getFinishTaskCount());
    }

    @Test
    void failedWorkerWakesWriterWaitingForMoreInput() throws Exception {
        startJdbcWorker();
        ReflectionTestUtils.setField(task, "groupInsertValues", new HashMap<>());
        ReflectionTestUtils.setField(task, "batchSize", 1);
        ReflectionTestUtils.setField(task, "columnNumber", 1);
        when(batch.get(0).getColumnNumber()).thenReturn(1);
        CountDownLatch waitingForInput = new CountDownLatch(1);
        CountDownLatch readerFinished = new CountDownLatch(1);
        RecordReceiver receiver = mock(RecordReceiver.class);
        when(receiver.getFromReader()).thenReturn(batch.get(0)).thenAnswer(call -> {
            waitingForInput.countDown();
            try {
                readerFinished.await();
            } catch (InterruptedException e) {
                throw new IllegalStateException("input interrupted", e);
            }
            return null;
        });
        RuntimeException failure = new IndexOutOfBoundsException("column index 5");
        doAnswer(call -> {
            assertTrue(waitingForInput.await(5, TimeUnit.SECONDS));
            throw failure;
        }).when(task).doOneInsert(connection, batch);

        try {
            Future<?> result = producer.submit(() -> {
                try (MockedStatic<ColumnMetaCache> ignored = mockStatic(ColumnMetaCache.class)) {
                    task.startWriteWithConnection(receiver, null, connection);
                }
            });
            assertWorkerFailure(result, failure);
        } finally {
            readerFinished.countDown();
        }
    }

    @Test
    void failedWorkerUnblocksProducerWhenQueueIsFull() throws Exception {
        startJdbcWorker();
        RuntimeException failure = new IllegalStateException("write failed");
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch queueFull = new CountDownLatch(1);
        doAnswer(call -> {
            writing.countDown();
            assertTrue(queueFull.await(5, TimeUnit.SECONDS));
            throw failure;
        }).when(task).doOneInsert(connection, batch);

        writer.addBatchRecords(batch);
        assertTrue(writing.await(5, TimeUnit.SECONDS));
        writer.addBatchRecords(batch);
        writer.addBatchRecords(batch);
        assertEquals(2, writer.getTaskQueueSize());
        // The producer checks MemStore on each timed offer, including when the queue is full.
        when(monitor.getConn()).thenAnswer(call -> {
            queueFull.countDown();
            return connection;
        });
        Future<?> enqueue = producer.submit(() -> {
            writer.addBatchRecords(batch);
            return null;
        });
        assertWorkerFailure(enqueue, failure);
    }

    @Test
    @DisplayName("字段超长只上报失败行，调度器按 record 阈值判定作业结果")
    void oversizedColumnFallsBackToSingleRowsAndHonorsRecordLimit() throws Exception {
        config.set(Config.FAIL_TRY_COUNT, 2);
        Record valid = new DefaultRecord();
        valid.addColumn(new StringColumn("ok"));
        Record oversized = new DefaultRecord();
        oversized.addColumn(new StringColumn("too long"));
        Communication communication = new Communication();
        ReflectionTestUtils.setField(task, "taskPluginCollector", new HttpPluginCollector(config, communication, PluginType.WRITER));
        ReflectionTestUtils.setField(task, "writeRecordSql", INSERT_SQL);
        ReflectionTestUtils.setField(task, "columnNumber", 1);
        ReflectionTestUtils.setField(task, "resultSetMetaData", Triple.of(Collections.singletonList("c"),
                Collections.singletonList(Types.VARCHAR), Collections.singletonList("VARCHAR")));

        PreparedStatement batchStatement = mock(PreparedStatement.class);
        PreparedStatement rowStatement = mock(PreparedStatement.class);
        when(connection.prepareStatement(INSERT_SQL)).thenReturn(batchStatement, rowStatement);
        when(batchStatement.executeBatch()).thenThrow(new BatchUpdateException("value too large", "22001", 12899, new int[0]));
        when(rowStatement.execute()).thenReturn(false).thenThrow(new SQLException("value too large", "22001", 12899));

        startJdbcWorker();
        writer.addBatchRecords(Arrays.asList(valid, oversized));
        producer.submit(task::waitTaskFinish).get(5, TimeUnit.SECONDS);
        verify(batchStatement).executeBatch();
        verify(connection).rollback();
        verify(rowStatement, times(2)).execute();
        assertEquals(1L, communication.getLongCounter(CommunicationTool.WRITE_FAILED_RECORDS).longValue());
        assertEquals(oversized.getByteSize(), communication.getLongCounter(CommunicationTool.WRITE_FAILED_BYTES).longValue());

        // The writer has drained its queue. The job outcome still depends on the dirty-record limit.
        communication.setState(State.SUCCEEDED);
        AbstractContainerCommunicator communicator = mock(AbstractContainerCommunicator.class);
        when(communicator.collect()).thenReturn(communication);
        StandAloneScheduler scheduler = spy(new StandAloneScheduler(communicator));
        doNothing().when(scheduler).startAllTaskGroup(anyList());
        Configuration job = Configuration.from("{\"job\":{\"content\":[{}],\"setting\":{\"errorLimit\":{\"record\":0}}}}");
        DataXException failure = assertThrows(DataXException.class, () -> scheduler.schedule(Collections.singletonList(job)));
        assertEquals(FrameworkErrorCode.PLUGIN_DIRTY_DATA_LIMIT_EXCEED, failure.getErrorCode());
        job.set("job.setting.errorLimit.record", 1);
        scheduler.schedule(Collections.singletonList(job));
    }

    @Test
    @DisplayName("未提供 SQLState 时也能按 12899 识别字段超长，死锁仍可重试")
    void distinguishesColumnOverflowFromDeadlock() {
        assertFalse(ObWriterUtils.isRecoverableError(new SQLException("value too large", null, 12899)));
        assertTrue(ObWriterUtils.isRecoverableError(new SQLException("deadlock", "40001", 1213)));
    }

    @Test
    void successfulLastBatchCompletesNormally() throws Exception {
        startJdbcWorker();
        doNothing().when(task).doOneInsert(connection, batch);
        writer.addBatchRecords(batch);
        producer.submit(task::waitTaskFinish).get(5, TimeUnit.SECONDS);
        assertEquals(1, writer.getFinishTaskCount());
    }

    @Test
    void failedDirectLoadSkipsCommit() throws Exception {
        ReflectionTestUtils.setField(task, "directPath", true);
        doReturn("failed_direct_load").when(task).getTable();
        DirectPathConnection directConnection = mock(DirectPathConnection.class);
        DirectPathPreparedStatement statement = mock(DirectPathPreparedStatement.class);
        when(directConnection.createStatement()).thenReturn(statement);
        SQLException failure = new SQLException("direct load failed");
        when(statement.executeBatch()).thenThrow(failure);
        try (MockedConstruction<DirectPathConnHolder> holders = mockConstruction(DirectPathConnHolder.class,
                (holder, context) -> when(holder.getConn()).thenReturn(directConnection))) {
            writer.start();
            Future<?> result = producer.submit(() -> {
                writer.addBatchRecords(batch);
                task.waitTaskFinish();
                return null;
            });
            assertWorkerFailure(result, failure);
            assertEquals(0, writer.getFinishTaskCount());
            verify(holders.constructed().get(0), never()).doCommit();
        } finally {
            Table table = TableCache.getInstance().getTable("test", task.getTable());
            table.setError(null);
            table.setStatus(Table.Status.INITIAL);
        }
    }

    private void assertWorkerFailure(Future<?> result, Throwable expected) {
        ExecutionException failure = assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
        assertTrue(failure.getCause() instanceof DataXException);
        assertSame(expected, failure.getCause().getCause());
    }
}
