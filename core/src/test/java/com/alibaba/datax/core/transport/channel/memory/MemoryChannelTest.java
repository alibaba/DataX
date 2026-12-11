package com.alibaba.datax.core.transport.channel.memory;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.statistics.communication.Communication;
import com.alibaba.datax.core.statistics.communication.CommunicationTool;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import com.alibaba.datax.core.transport.record.TerminateRecord;
import com.alibaba.datax.core.util.container.CoreConstant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MemoryChannel 是 reader 与 writer 之间的有界队列：push/pull 的阻塞语义、
 * TerminateRecord 结束标志以及读写字节统计都不能出错，否则会出现数据丢失或任务hang住。
 */
public class MemoryChannelTest {

    private static Configuration channelConfig(int capacity, int byteCapacity) {
        return Configuration.from("{\"core\": {" +
                "\"container\": {\"taskGroup\": {\"id\": 0}}," +
                "\"transport\": {\"channel\": {\"capacity\": " + capacity +
                ", \"byteCapacity\": " + byteCapacity + "}, " +
                "\"exchanger\": {\"bufferSize\": 10}}}}");
    }

    private static DefaultRecord record(String value) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn(value));
        return record;
    }

    @Test
    @DisplayName("push/pull 按 FIFO 顺序传输数据")
    public void testPushAndPull() {
        MemoryChannel channel = new MemoryChannel(channelConfig(10, 1024 * 1024));
        channel.setCommunication(new Communication());

        channel.push(record("first"));
        channel.push(record("second"));

        assertEquals("first", channel.pull().getColumn(0).asString());
        assertEquals("second", channel.pull().getColumn(0).asString());
        assertTrue(channel.isEmpty());
        assertEquals(0, channel.size());
    }

    @Test
    @DisplayName("批量 push/pull 保持顺序并清空源集合")
    public void testPushAllAndPullAll() {
        MemoryChannel channel = new MemoryChannel(channelConfig(10, 1024 * 1024));
        channel.setCommunication(new Communication());

        List<Record> buffer = new ArrayList<Record>();
        buffer.add(record("a"));
        buffer.add(record("b"));
        channel.pushAll(buffer);

        List<Record> pulled = new ArrayList<Record>();
        channel.pullAll(pulled);
        assertEquals(2, pulled.size());
        assertEquals("a", pulled.get(0).getColumn(0).asString());
        assertEquals("b", pulled.get(1).getColumn(0).asString());
    }

    @Test
    @DisplayName("close 之后 pull 能读到 TerminateRecord 结束标志")
    public void testCloseWritesTerminateRecord() {
        MemoryChannel channel = new MemoryChannel(channelConfig(10, 1024 * 1024));
        channel.setCommunication(new Communication());
        assertFalse(channel.isClosed());

        channel.close();
        assertTrue(channel.isClosed());

        Record record = channel.pull();
        assertSame(TerminateRecord.get(), record);
    }

    @Test
    @DisplayName("close 之后仍可以重新 open")
    public void testReopen() {
        MemoryChannel channel = new MemoryChannel(channelConfig(10, 1024 * 1024));
        channel.setCommunication(new Communication());
        channel.close();
        channel.open();
        assertFalse(channel.isClosed());
    }

    @Test
    @DisplayName("读写统计会累加到 Communication")
    public void testStatistics() {
        MemoryChannel channel = new MemoryChannel(channelConfig(10, 1024 * 1024));
        Communication communication = new Communication();
        channel.setCommunication(communication);

        channel.push(record("abcd"));
        channel.pull();

        assertEquals(1L, communication.getLongCounter(CommunicationTool.READ_SUCCEED_RECORDS));
        assertEquals(4L, communication.getLongCounter(CommunicationTool.READ_SUCCEED_BYTES));
        assertEquals(1L, communication.getLongCounter(CommunicationTool.WRITE_RECEIVED_RECORDS));
        assertEquals(4L, communication.getLongCounter(CommunicationTool.WRITE_RECEIVED_BYTES));
    }

    @Test
    @DisplayName("pull 到的结束哨兵 TerminateRecord 不计入写入统计")
    public void testTerminateRecordNotCountedInWriteStatistics() {
        MemoryChannel channel = new MemoryChannel(channelConfig(10, 1024 * 1024));
        Communication communication = new Communication();
        channel.setCommunication(communication);

        channel.push(record("abcd"));
        channel.close();

        assertEquals("abcd", channel.pull().getColumn(0).asString());
        assertSame(TerminateRecord.get(), channel.pull());

        // 读侧只有 1 条真实记录，结束哨兵走 pushTerminate 不计数
        assertEquals(1L, communication.getLongCounter(CommunicationTool.READ_SUCCEED_RECORDS));
        assertEquals(4L, communication.getLongCounter(CommunicationTool.READ_SUCCEED_BYTES));
        // 写侧同样只算真实数据，结束哨兵不是一条写入记录
        assertEquals(1L, communication.getLongCounter(CommunicationTool.WRITE_RECEIVED_RECORDS));
        assertEquals(4L, communication.getLongCounter(CommunicationTool.WRITE_RECEIVED_BYTES));
    }

    @Test
    @DisplayName("pullAll 批量拉取时结束哨兵不计入写入统计")
    public void testTerminateRecordNotCountedInPullAllStatistics() {
        MemoryChannel channel = new MemoryChannel(channelConfig(10, 1024 * 1024));
        Communication communication = new Communication();
        channel.setCommunication(communication);

        List<Record> buffer = new ArrayList<Record>();
        buffer.add(record("a"));
        buffer.add(record("bb"));
        channel.pushAll(buffer);
        channel.close();

        List<Record> pulled = new ArrayList<Record>();
        channel.pullAll(pulled);
        assertEquals(3, pulled.size());
        assertSame(TerminateRecord.get(), pulled.get(2));

        assertEquals(2L, communication.getLongCounter(CommunicationTool.READ_SUCCEED_RECORDS));
        assertEquals(2L, communication.getLongCounter(CommunicationTool.WRITE_RECEIVED_RECORDS));
        assertEquals(3L, communication.getLongCounter(CommunicationTool.WRITE_RECEIVED_BYTES));
    }

    @Test
    @DisplayName("clear 清空队列内容")
    public void testClear() {
        MemoryChannel channel = new MemoryChannel(channelConfig(10, 1024 * 1024));
        channel.setCommunication(new Communication());
        channel.push(record("a"));
        assertEquals(1, channel.size());

        channel.clear();
        assertEquals(0, channel.size());
        assertTrue(channel.isEmpty());
    }

    @Test
    @DisplayName("容量为 0 时构造失败，避免无界队列")
    public void testInvalidCapacity() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new MemoryChannel(channelConfig(0, 1024)));
        assertTrue(e.getMessage().contains("容量"), e.getMessage());
    }

    @Test
    @DisplayName("阻塞读：push 之后另一个线程才能拿到数据")
    public void testPullBlocksUntilPush() throws Exception {
        final MemoryChannel channel = new MemoryChannel(channelConfig(10, 1024 * 1024));
        channel.setCommunication(new Communication());

        final AtomicReference<String> pulled = new AtomicReference<String>();
        Thread consumer = new Thread(new Runnable() {
            @Override
            public void run() {
                pulled.set(channel.pull().getColumn(0).asString());
            }
        });
        consumer.setDaemon(true);
        consumer.start();

        // 消费者刚开始应该被阻塞
        Thread.sleep(200);
        assertEquals(null, pulled.get());

        channel.push(record("late"));
        consumer.join(5000);
        assertEquals("late", pulled.get());
    }
}