package com.alibaba.datax.core.transport.channel;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.transport.channel.memory.MemoryChannel;
import com.alibaba.datax.core.util.container.CoreConstant;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ChannelSpeedTest {

    private Configuration channelConfig() {
        Configuration config = Configuration.newDefault();
        config.set(CoreConstant.DATAX_CORE_CONTAINER_TASKGROUP_ID, 0);
        config.set(CoreConstant.DATAX_CORE_TRANSPORT_EXCHANGER_BUFFERSIZE, 10);
        config.set(CoreConstant.DATAX_CORE_TRANSPORT_CHANNEL_SPEED_RECORD, 10000);
        config.set(CoreConstant.DATAX_CORE_TRANSPORT_CHANNEL_SPEED_BYTE, 1048576);
        return config;
    }

    @Test
    void capsRecordSpeedWhenTheJobLimitIsBelowOneChannel() {
        Configuration config = channelConfig();
        config.set(CoreConstant.DATAX_JOB_SETTING_SPEED_RECORD, 500);

        Channel channel = new MemoryChannel(config);
        assertEquals(500, channel.recordSpeed);
        assertEquals(1048576, channel.getByteSpeed());
    }

    @Test
    void capsByteSpeedWithoutRaisingAStricterRecordLimit() {
        Configuration config = channelConfig();
        config.set(CoreConstant.DATAX_JOB_SETTING_SPEED_BYTE, 65536);
        config.set(CoreConstant.DATAX_JOB_SETTING_SPEED_RECORD, 20000);

        Channel channel = new MemoryChannel(config);
        assertEquals(65536, channel.getByteSpeed());
        assertEquals(10000, channel.recordSpeed);
    }

    @Test
    void ignoresNonPositiveJobLimits() {
        Configuration config = channelConfig();
        config.set(CoreConstant.DATAX_JOB_SETTING_SPEED_RECORD, -1);
        config.set(CoreConstant.DATAX_JOB_SETTING_SPEED_BYTE, 0);

        Channel channel = new MemoryChannel(config);
        assertEquals(10000, channel.recordSpeed);
        assertEquals(1048576, channel.getByteSpeed());
    }

    @Test
    void keepsChannelLimitsDisabledWhenNoJobLimitIsSet() {
        Configuration config = channelConfig();
        config.set(CoreConstant.DATAX_CORE_TRANSPORT_CHANNEL_SPEED_RECORD, -1);
        config.set(CoreConstant.DATAX_CORE_TRANSPORT_CHANNEL_SPEED_BYTE, -1);

        Channel channel = new MemoryChannel(config);
        assertEquals(-1, channel.recordSpeed);
        assertEquals(-1, channel.getByteSpeed());
    }
}
