package com.alibaba.datax.core.transport.channel;

import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.statistics.communication.Communication;
import com.alibaba.datax.core.transport.channel.memory.MemoryChannel;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import com.alibaba.datax.core.util.container.CoreConstant;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

class ChannelFlowControlTest {

    @Test
    void recordLimitAppliesToConsecutiveBatches() throws InterruptedException {
        checkConsecutiveBatches(50, -1);
    }

    @Test
    void byteLimitAppliesToConsecutiveBatches() throws InterruptedException {
        checkConsecutiveBatches(-1, 200);
    }

    private void checkConsecutiveBatches(long recordsPerSecond, long bytesPerSecond)
            throws InterruptedException {
        Configuration config = Configuration.newDefault();
        config.set(CoreConstant.DATAX_CORE_CONTAINER_TASKGROUP_ID, 0);
        config.set(CoreConstant.DATAX_CORE_TRANSPORT_EXCHANGER_BUFFERSIZE, 10);
        config.set(CoreConstant.DATAX_CORE_TRANSPORT_CHANNEL_FLOWCONTROLINTERVAL, 20);
        config.set(CoreConstant.DATAX_CORE_TRANSPORT_CHANNEL_SPEED_RECORD, recordsPerSecond);
        config.set(CoreConstant.DATAX_CORE_TRANSPORT_CHANNEL_SPEED_BYTE, bytesPerSecond);
        Channel channel = new MemoryChannel(config);
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn("data"));

        // Each batch has 10 records (40 bytes) and needs 200 ms at the configured rate.
        long start = System.nanoTime();
        channel.setCommunication(new Communication());
        for (int i = 0; i < 2; i++) {
            Thread.sleep(40); // Cross the sampling interval even after the first throttle.
            channel.pushAll(Collections.nCopies(10, record));
        }
        // Only bound the minimum. Scheduling delays on slow CI machines are harmless.
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(elapsed >= 350, "Two batches took only " + elapsed + " ms");
    }
}
