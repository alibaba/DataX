package com.alibaba.datax.plugin.reader.hbase11xreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

class Hbase11xReaderTest {
    private final Hbase11xReader.Task reader = new Hbase11xReader.Task();
    private final TaskPluginCollector collector = mock(TaskPluginCollector.class);
    private final RecordSender sender = mock(RecordSender.class);
    private final NormalTask task = mock(NormalTask.class, CALLS_REAL_METHODS);
    private final ResultScanner scanner = mock(ResultScanner.class);
    private final ResultScanner reopened = mock(ResultScanner.class);

    @BeforeEach
    void setUp() throws Exception {
        reader.setTaskPluginCollector(collector);
        FieldUtils.writeField(reader, "hbaseTaskProxy", task, true);
        // Exercise the real fetch and conversion paths without opening an HBase connection.
        task.resultScanner = scanner;
        task.htable = mock(Table.class);
        task.scan = new Scan();
        when(task.htable.getScanner(task.scan)).thenReturn(reopened);
        FieldUtils.writeField(task, "hbaseColumnCells", Collections.singletonList(
                new HbaseColumnCell.Builder(ColumnType.INT).columnName("rowkey").build()), true);
        when(sender.createRecord()).thenReturn(mock(Record.class));
    }

    @Test
    void failsWhenReopenedScannerTimesOut() throws Exception {
        IOException timeout = new SocketTimeoutException("scanner timed out");
        when(scanner.next()).thenThrow(timeout);
        // End the old loop deterministically if it tries to read again.
        when(reopened.next()).thenThrow(timeout).thenReturn(null);

        DataXException failure = assertThrows(DataXException.class, () -> reader.startRead(sender));

        assertSame(timeout, failure.getCause());
        verify(reopened).next();
        verifyZeroInteractions(collector);
        verify(sender, never()).flush();
    }

    @Test
    void doesNotTreatUncheckedScannerFailureAsDirtyData() throws Exception {
        MultiVersionFixedColumnTask multi = mock(MultiVersionFixedColumnTask.class, CALLS_REAL_METHODS);
        multi.resultScanner = scanner;
        FieldUtils.writeField(reader, "hbaseTaskProxy", multi, true);
        IllegalStateException failure = new IllegalStateException("scanner closed");
        when(scanner.next()).thenThrow(failure).thenReturn(null);

        DataXException thrown = assertThrows(DataXException.class, () -> reader.startRead(sender));

        assertSame(failure, thrown.getCause());
        verify(scanner).next();
        verifyZeroInteractions(collector);
    }

    @Test
    void emptyReopenedScannerFinishesNormally() throws Exception {
        when(scanner.next()).thenReturn(row(Bytes.toBytes(42))).thenThrow(new IOException());
        when(reopened.next()).thenReturn(null);

        reader.startRead(sender);

        verify(reopened).next();
        verifyZeroInteractions(collector);
        verify(sender).sendToWriter(any(Record.class));
        verify(sender).flush();
    }

    @Test
    void skipsOnlyTheBadRowAndResumesAfterScannerRecovery() throws Exception {
        Record bad = mock(Record.class);
        Record good = mock(Record.class);
        when(sender.createRecord()).thenReturn(bad, good);
        Result invalid = row(new byte[]{1});
        when(scanner.next()).thenReturn(invalid).thenThrow(new IOException());
        when(reopened.next()).thenReturn(invalid, row(Bytes.toBytes(42)), null);

        reader.startRead(sender);

        verify(collector).collectDirtyRecord(same(bad), isA(IllegalArgumentException.class));
        verifyNoMoreInteractions(collector);
        verify(sender).sendToWriter(good);
        verify(sender, never()).sendToWriter(bad);
        verify(sender).flush();
    }

    private static Result row(byte[] key) {
        return Result.create(Collections.singletonList(
                new KeyValue(key, Bytes.toBytes("f"), Bytes.toBytes("q"), Bytes.toBytes("v"))));
    }
}
