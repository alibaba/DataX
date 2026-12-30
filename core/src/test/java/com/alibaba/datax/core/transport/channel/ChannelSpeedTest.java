package com.alibaba.datax.core.transport.channel;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.transport.channel.memory.MemoryChannel;
import com.alibaba.datax.core.util.container.CoreConstant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 限速配置从简后的单通道限速推导：
 * 只读 job.setting.speed.byte/record（>0 即生效）+ 内部总通道数键，
 * 把作业总限速均分到每个通道；不再读 core.transport.channel.speed.*，无 throttle 开关。
 */
class ChannelSpeedTest {

    private static Configuration config(long jobByte, long jobRecord, int totalChannels) {
        Configuration c = Configuration.newDefault();
        c.set(CoreConstant.DATAX_CORE_CONTAINER_TASKGROUP_ID, 0);
        c.set(CoreConstant.DATAX_CORE_TRANSPORT_EXCHANGER_BUFFERSIZE, 32);
        c.set(CoreConstant.DATAX_CORE_TRANSPORT_CHANNEL_CAPACITY, 2048);
        c.set(CoreConstant.DATAX_CORE_CONTAINER_JOB_CHANNEL, totalChannels);
        if (jobByte > 0) {
            c.set(CoreConstant.DATAX_JOB_SETTING_SPEED_BYTE, jobByte);
        }
        if (jobRecord > 0) {
            c.set(CoreConstant.DATAX_JOB_SETTING_SPEED_RECORD, jobRecord);
        }
        return c;
    }

    @Test
    @DisplayName("单通道：byte 总量即单通道限速")
    void singleChannelByte() {
        Channel ch = new MemoryChannel(config(65536, 0, 1));
        assertEquals(65536, ch.getByteSpeed());
        assertEquals(-1, ch.recordSpeed);
    }

    @Test
    @DisplayName("4 通道：byte 总量均分 65536/4=16384")
    void byteSplitAcrossChannels() {
        Channel ch = new MemoryChannel(config(65536, 0, 4));
        assertEquals(16384, ch.getByteSpeed());
        assertEquals(-1, ch.recordSpeed);
    }

    @Test
    @DisplayName("单通道：record 总量即单通道限速")
    void singleChannelRecord() {
        Channel ch = new MemoryChannel(config(0, 500, 1));
        assertEquals(500, ch.recordSpeed);
        assertEquals(-1, ch.getByteSpeed());
    }

    @Test
    @DisplayName("4 通道：record 总量均分 500/4=125")
    void recordSplitAcrossChannels() {
        Channel ch = new MemoryChannel(config(0, 500, 4));
        assertEquals(125, ch.recordSpeed);
        assertEquals(-1, ch.getByteSpeed());
    }

    @Test
    @DisplayName("byte+record 同时设：两维各自均分")
    void bothDimensions() {
        Channel ch = new MemoryChannel(config(65536, 500, 2));
        assertEquals(32768, ch.getByteSpeed());
        assertEquals(250, ch.recordSpeed);
    }

    @Test
    @DisplayName("未设 byte/record：不限速")
    void noLimitWhenAbsent() {
        Channel ch = new MemoryChannel(config(0, 0, 1));
        assertEquals(-1, ch.getByteSpeed());
        assertEquals(-1, ch.recordSpeed);
    }

    @Test
    @DisplayName("总量<通道数：整除为 0 时至少取 1，避免退化成不限速")
    void totalLessThanChannels() {
        Channel ch = new MemoryChannel(config(3, 0, 5));
        assertEquals(1, ch.getByteSpeed());
    }

    @Test
    @DisplayName("旧 core.transport.channel.speed.* 键被忽略（不再生效）")
    void legacyCoreKeysIgnored() {
        Configuration c = config(0, 0, 1);
        c.set("core.transport.channel.speed.byte", 1048576);
        c.set("core.transport.channel.speed.record", 10000);
        Channel ch = new MemoryChannel(c);
        assertEquals(-1, ch.getByteSpeed());
        assertEquals(-1, ch.recordSpeed);
    }
}