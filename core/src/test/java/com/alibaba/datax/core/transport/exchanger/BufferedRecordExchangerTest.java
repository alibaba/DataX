package com.alibaba.datax.core.transport.exchanger;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.statistics.communication.Communication;
import com.alibaba.datax.core.statistics.communication.CommunicationTool;
import com.alibaba.datax.core.transport.channel.Channel;
import com.alibaba.datax.core.transport.channel.memory.MemoryChannel;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import com.alibaba.datax.core.transport.record.TerminateRecord;
import com.alibaba.datax.core.util.container.CoreConstant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * BufferedRecordExchanger 是 reader 侧"攒批 + 交给 channel"的实现：
 * 批满自动 flush、单条超大记录记为脏数据、shutdown 后拒绝写入。
 * 这里用 Mockito 校验它与 Channel / TaskPluginCollector 的交互契约。
 */
public class BufferedRecordExchangerTest {

    private static Configuration config(int bufferSize, int byteCapacity) {
        return Configuration.from("{\"core\": {" +
                "\"container\": {\"taskGroup\": {\"id\": 0}}," +
                "\"transport\": {\"channel\": {\"capacity\": 16, \"byteCapacity\": " + byteCapacity + "}," +
                "\"exchanger\": {\"bufferSize\": " + bufferSize + "}}}}");
    }

    private static Channel mockChannel(Configuration configuration) {
        Channel channel = mock(Channel.class);
        when(channel.getConfiguration()).thenReturn(configuration);
        when(channel.getCapacity()).thenReturn(
                configuration.getInt(CoreConstant.DATAX_CORE_TRANSPORT_CHANNEL_CAPACITY));
        return channel;
    }

    private static DefaultRecord record(String value) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn(value));
        return record;
    }

    @Test
    @DisplayName("createRecord 返回默认 Record 实现")
    public void testCreateRecord() {
        Configuration configuration = config(2, 1024 * 1024);
        Channel channel = mockChannel(configuration);

        BufferedRecordExchanger exchanger = new BufferedRecordExchanger(
                channel, mock(TaskPluginCollector.class));
        Record record = exchanger.createRecord();
        assertTrue(record instanceof DefaultRecord);
        assertEquals(0, record.getColumnNumber());
    }

    @Test
    @DisplayName("缓冲区满时自动 flush 到 channel")
    public void testAutoFlushWhenBufferFull() {
        Configuration configuration = config(2, 1024 * 1024);
        Channel channel = mockChannel(configuration);
        TaskPluginCollector collector = mock(TaskPluginCollector.class);

        // channel 收到的 buffer 会被复用并 clear，因此这里在调用发生时立即做快照
        final List<Record> flushed = new ArrayList<Record>();
        doAnswer(invocation -> {
            Collection<Record> records = invocation.getArgument(0);
            flushed.addAll(records);
            return null;
        }).when(channel).pushAll(any(Collection.class));

        BufferedRecordExchanger exchanger = new BufferedRecordExchanger(channel, collector);
        exchanger.sendToWriter(record("a"));
        exchanger.sendToWriter(record("b"));
        // 未满（bufferSize=2），不应该下发给 channel
        verify(channel, never()).pushAll(any(Collection.class));

        exchanger.sendToWriter(record("c"));
        verify(channel, times(1)).pushAll(any(Collection.class));
        assertEquals(2, flushed.size());
        assertEquals("a", flushed.get(0).getColumn(0).asString());
        assertEquals("b", flushed.get(1).getColumn(0).asString());
    }

    @Test
    @DisplayName("terminate 会 flush 并写入 TerminateRecord 哨兵")
    public void testTerminate() {
        Configuration configuration = config(10, 1024 * 1024);
        Channel channel = mockChannel(configuration);

        BufferedRecordExchanger exchanger = new BufferedRecordExchanger(
                channel, mock(TaskPluginCollector.class));
        exchanger.sendToWriter(record("a"));
        exchanger.terminate();

        verify(channel).pushAll(any(Collection.class));
        ArgumentCaptor<TerminateRecord> captor = ArgumentCaptor.forClass(TerminateRecord.class);
        verify(channel).pushTerminate(captor.capture());
        assertEquals(TerminateRecord.get(), captor.getValue());
    }

    @Test
    @DisplayName("超过 byteCapacity 的单条记录被记为脏数据且不进入缓冲区")
    public void testOversizedRecordCollectedAsDirty() {
        // byteCapacity 设为 1 字节，任何一条正常记录都会超限
        Configuration configuration = config(10, 1);
        Channel channel = mockChannel(configuration);
        TaskPluginCollector collector = mock(TaskPluginCollector.class);

        BufferedRecordExchanger exchanger = new BufferedRecordExchanger(channel, collector);
        exchanger.sendToWriter(record("too-large"));

        verify(collector).collectDirtyRecord(any(Record.class), any(Throwable.class));
        verify(channel, never()).pushAll(any(Collection.class));
    }

    @Test
    @DisplayName("shutdown 之后写入抛出 SHUT_DOWN_TASK")
    public void testShutdownRejectsWrite() {
        Configuration configuration = config(10, 1024 * 1024);
        Channel channel = mockChannel(configuration);

        BufferedRecordExchanger exchanger = new BufferedRecordExchanger(
                channel, mock(TaskPluginCollector.class));
        exchanger.shutdown();

        DataXException e = assertThrows(DataXException.class,
                () -> exchanger.sendToWriter(record("a")));
        assertEquals(CommonErrorCode.SHUT_DOWN_TASK, e.getErrorCode());

        assertEquals(CommonErrorCode.SHUT_DOWN_TASK,
                assertThrows(DataXException.class, exchanger::terminate).getErrorCode());
        assertEquals(CommonErrorCode.SHUT_DOWN_TASK,
                assertThrows(DataXException.class, exchanger::flush).getErrorCode());
        assertEquals(CommonErrorCode.SHUT_DOWN_TASK,
                assertThrows(DataXException.class, exchanger::getFromReader).getErrorCode());
    }

    @Test
    @DisplayName("与真实 MemoryChannel 配合时，writer 侧可以完整消费所有记录")
    public void testWithRealChannel() {
        Configuration configuration = config(2, 1024 * 1024);
        MemoryChannel channel = new MemoryChannel(configuration);
        channel.setCommunication(new Communication());
        TaskPluginCollector collector = mock(TaskPluginCollector.class);

        BufferedRecordExchanger exchanger = new BufferedRecordExchanger(channel, collector);
        exchanger.sendToWriter(record("a"));
        exchanger.sendToWriter(record("b"));
        exchanger.sendToWriter(record("c"));
        exchanger.terminate();

        List<String> received = new ArrayList<String>();
        Record record;
        while ((record = exchanger.getFromReader()) != null) {
            received.add(record.getColumn(0).asString());
        }
        assertEquals(3, received.size());
        assertEquals("a", received.get(0));
        assertEquals("b", received.get(1));
        assertEquals("c", received.get(2));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(5)
    @DisplayName("缓冲区大于通道容量时，两种发送端都能按序传输并结束")
    public void testBufferLargerThanChannel(boolean withTransformer) throws Exception {
        Configuration configuration = config(3, 1024 * 1024);
        configuration.set(CoreConstant.DATAX_CORE_TRANSPORT_CHANNEL_CAPACITY, 2);
        MemoryChannel channel = new MemoryChannel(configuration);
        Communication communication = new Communication();
        channel.setCommunication(communication);
        TaskPluginCollector collector = mock(TaskPluginCollector.class);
        RecordSender sender = withTransformer
                ? new BufferedRecordTransformerExchanger(0, 0, channel, communication,
                        collector, Collections.emptyList())
                : new BufferedRecordExchanger(channel, collector);
        BufferedRecordExchanger receiver = new BufferedRecordExchanger(channel, collector);
        ExecutorService writer = Executors.newSingleThreadExecutor();
        try {
            Future<?> consumed = writer.submit(() -> {
                for (int i = 0; i < 5; i++) {
                    assertEquals(String.valueOf(i), receiver.getFromReader().getColumn(0).asString());
                }
                assertNull(receiver.getFromReader());
            });
            for (int i = 0; i < 5; i++) {
                sender.sendToWriter(record(String.valueOf(i)));
            }
            sender.terminate();
            consumed.get();
            assertEquals(5L, communication.getLongCounter(CommunicationTool.READ_SUCCEED_RECORDS));
            assertEquals(5L, communication.getLongCounter(CommunicationTool.READ_SUCCEED_BYTES));
            assertEquals(5L, communication.getLongCounter(CommunicationTool.WRITE_RECEIVED_RECORDS));
            assertEquals(5L, communication.getLongCounter(CommunicationTool.WRITE_RECEIVED_BYTES));
        } finally {
            writer.shutdownNow();
        }
    }

    @Test
    @DisplayName("getFromReader 读到 TerminateRecord 时返回 null 表示结束")
    public void testGetFromReaderReturnsNullOnTerminate() {
        Configuration configuration = config(10, 1024 * 1024);
        Channel channel = mockChannel(configuration);
        doAnswer(invocation -> {
            Collection<Record> records = invocation.getArgument(0);
            records.add(TerminateRecord.get());
            return null;
        }).when(channel).pullAll(any(Collection.class));

        BufferedRecordExchanger exchanger = new BufferedRecordExchanger(
                channel, mock(TaskPluginCollector.class));
        assertNull(exchanger.getFromReader());
        verify(channel).pullAll(any(Collection.class));
    }

    @Test
    @DisplayName("shutdown 时清理缓冲区与 channel，不向上抛异常")
    public void testShutdownSwallowsChannelError() {
        Configuration configuration = config(10, 1024 * 1024);
        Channel channel = mockChannel(configuration);
        doThrow(new RuntimeException("clear failed")).when(channel).clear();

        BufferedRecordExchanger exchanger = new BufferedRecordExchanger(
                channel, mock(TaskPluginCollector.class));
        exchanger.shutdown();
        verify(channel).clear();
        verify(channel, never()).pushAll(any(Collection.class));
    }
}
