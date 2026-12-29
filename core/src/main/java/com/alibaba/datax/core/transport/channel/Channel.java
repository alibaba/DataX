package com.alibaba.datax.core.transport.channel;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.statistics.communication.Communication;
import com.alibaba.datax.core.statistics.communication.CommunicationTool;
import com.alibaba.datax.core.transport.record.TerminateRecord;
import com.alibaba.datax.core.util.container.CoreConstant;
import org.apache.commons.lang.Validate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;

/**
 * Created by jingxing on 14-8-25.
 * <p/>
 * 统计和限速都在这里
 */
public abstract class Channel {

    private static final Logger LOG = LoggerFactory.getLogger(Channel.class);

    protected int taskGroupId;

    protected int capacity;

    protected int byteCapacity;

    protected long byteSpeed; // bps: bytes/s

    protected long recordSpeed; // tps: records/s

    protected volatile boolean isClosed = false;

    protected Configuration configuration = null;

    protected volatile long waitReaderTime = 0;

    protected volatile long waitWriterTime = 0;

    private static Boolean isFirstPrint = true;

    private Communication currentCommunication;

    // 漏桶限速：按最长 1 分钟的滚动窗口核算“累计推送量 vs 限速允许量”，保证平均速率≤限速。
    // 窗口滚动重置界定信用/欠账累积，避免长时间空闲/背压后突发，也避免欠账无限累积。
    private long flowControlWindowStart = 0;
    private long flowControlWindowRecords = 0;
    private long flowControlWindowBytes = 0;
    private static final long FLOW_CONTROL_WINDOW_MS = 60_000L;
    // 单次 sleep 上限：大批次的补偿分摊到后续多次推送，避免一次性睡很久导致任务假死。
    private static final long FLOW_CONTROL_MAX_SLEEP_MS = 1_000L;

    public Channel(final Configuration configuration) {
        //channel的queue里默认record为1万条。原来为512条
        int capacity = configuration.getInt(
                CoreConstant.DATAX_CORE_TRANSPORT_CHANNEL_CAPACITY, 2048);
        // 限速只在 job.setting.speed 一处配置：byte/record >0 即把作业总限速
        // 按总通道数均分到本通道。不再读取 core.transport.channel.speed.*（已移除）。
        long jobByteSpeed = configuration.getLong(
                CoreConstant.DATAX_JOB_SETTING_SPEED_BYTE, 0);
        long jobRecordSpeed = configuration.getLong(
                CoreConstant.DATAX_JOB_SETTING_SPEED_RECORD, 0);
        int totalChannels = configuration.getInt(
                CoreConstant.DATAX_CORE_CONTAINER_JOB_CHANNEL, 1);
        long byteSpeed = perChannelSpeed(jobByteSpeed, totalChannels);
        long recordSpeed = perChannelSpeed(jobRecordSpeed, totalChannels);

        if (capacity <= 0) {
            throw new IllegalArgumentException(String.format(
                    "通道容量[%d]必须大于0.", capacity));
        }

        synchronized (isFirstPrint) {
            if (isFirstPrint) {
                Channel.LOG.info("Channel set byte_speed_limit to " + byteSpeed
                        + (byteSpeed <= 0 ? ", No bps activated." : "."));
                Channel.LOG.info("Channel set record_speed_limit to " + recordSpeed
                        + (recordSpeed <= 0 ? ", No tps activated." : "."));
                isFirstPrint = false;
            }
        }

        this.taskGroupId = configuration.getInt(
                CoreConstant.DATAX_CORE_CONTAINER_TASKGROUP_ID);
        this.capacity = capacity;
        this.byteSpeed = byteSpeed;
        this.recordSpeed = recordSpeed;
        //channel的queue默认大小为8M，原来为64M
        this.byteCapacity = configuration.getInt(
                CoreConstant.DATAX_CORE_TRANSPORT_CHANNEL_CAPACITY_BYTE, 8 * 1024 * 1024);
        this.configuration = configuration;
    }

    /**
     * 把作业总限速均分到单个通道。总量非正 → -1（不限速）。
     * 总量小于通道数时整除为 0 会退化成不限速，故至少取 1
     * （此时 N 个通道各限 1，总量最多超出设定值 N 个单位，可忽略）。
     */
    private static long perChannelSpeed(long jobTotalSpeed, int totalChannels) {
        if (jobTotalSpeed <= 0) {
            return -1;
        }
        int channels = totalChannels > 0 ? totalChannels : 1;
        long perChannel = jobTotalSpeed / channels;
        return perChannel > 0 ? perChannel : 1;
    }

    public void close() {
        this.isClosed = true;
    }

    public void open() {
        this.isClosed = false;
    }

    public boolean isClosed() {
        return isClosed;
    }

    public int getTaskGroupId() {
        return this.taskGroupId;
    }

    public int getCapacity() {
        return capacity;
    }

    public long getByteSpeed() {
        return byteSpeed;
    }

    public Configuration getConfiguration() {
        return this.configuration;
    }

    public void setCommunication(final Communication communication) {
        this.currentCommunication = communication;
    }

    public void push(final Record r) {
        Validate.notNull(r, "record不能为空.");
        this.doPush(r);
        this.statPush(1L, r.getByteSize());
    }

    public void pushTerminate(final TerminateRecord r) {
        Validate.notNull(r, "record不能为空.");
        this.doPush(r);

//        // 对 stage + 1
//        currentCommunication.setLongCounter(CommunicationTool.STAGE,
//                currentCommunication.getLongCounter(CommunicationTool.STAGE) + 1);
    }

    public void pushAll(final Collection<Record> rs) {
        Validate.notNull(rs);
        Validate.noNullElements(rs);
        this.doPushAll(rs);
        this.statPush(rs.size(), this.getByteSize(rs));
    }

    public Record pull() {
        Record record = this.doPull();
        // TerminateRecord 是 reader 结束生产的哨兵，不是真实数据，不计入写入统计
        if (!isTerminateRecord(record)) {
            this.statPull(1L, record.getByteSize());
        }
        return record;
    }

    public void pullAll(final Collection<Record> rs) {
        Validate.notNull(rs);
        this.doPullAll(rs);
        long recordSize = 0;
        long byteSize = 0;
        for (final Record each : rs) {
            // TerminateRecord 是 reader 结束生产的哨兵，不是真实数据，不计入写入统计
            if (isTerminateRecord(each)) {
                continue;
            }
            recordSize++;
            byteSize += each.getByteSize();
        }
        this.statPull(recordSize, byteSize);
    }

    protected abstract void doPush(Record r);

    protected abstract void doPushAll(Collection<Record> rs);

    protected abstract Record doPull();

    protected abstract void doPullAll(Collection<Record> rs);

    public abstract int size();

    public abstract boolean isEmpty();

    public abstract void clear();

    private long getByteSize(final Collection<Record> rs) {
        long size = 0;
        for (final Record each : rs) {
            size += each.getByteSize();
        }
        return size;
    }

    /**
     * 判断一条记录是否为 reader 结束生产的哨兵。
     * <p/>
     * 哨兵只用来通知 writer 收尾，不是一条数据，不能计入读写统计，
     * 否则 writeReceivedRecords / writeSucceedRecords 会比真实数据多出 task 数。
     */
    private static boolean isTerminateRecord(final Record record) {
        return record instanceof TerminateRecord;
    }

    private void statPush(long recordSize, long byteSize) {
        currentCommunication.increaseCounter(CommunicationTool.READ_SUCCEED_RECORDS,
                recordSize);
        currentCommunication.increaseCounter(CommunicationTool.READ_SUCCEED_BYTES,
                byteSize);
        //在读的时候进行统计waitCounter即可，因为写（pull）的时候可能正在阻塞，但读的时候已经能读到这个阻塞的counter数

        currentCommunication.setLongCounter(CommunicationTool.WAIT_READER_TIME, waitReaderTime);
        currentCommunication.setLongCounter(CommunicationTool.WAIT_WRITER_TIME, waitWriterTime);

        boolean isChannelByteSpeedLimit = (this.byteSpeed > 0);
        boolean isChannelRecordSpeedLimit = (this.recordSpeed > 0);
        if (!isChannelByteSpeedLimit && !isChannelRecordSpeedLimit) {
            return;
        }

        // 漏桶限速（最长 1 分钟滚动窗口）：窗口内按限速速率算“允许推送量”，
        // 实际推送量超出就 sleep 超出部分所需时间。每批含首批都参与，无初始突发，平均速率≤限速；
        // byte/record 两维取较严者。窗口滚动重置界定信用/欠账；单次 sleep 封顶，
        // 大批次补偿分摊到后续推送，避免一次性超长 sleep 看起来像假死。
        long now = System.currentTimeMillis();
        if (flowControlWindowStart == 0) {
            flowControlWindowStart = now;
        }
        if (now - flowControlWindowStart >= FLOW_CONTROL_WINDOW_MS) {
            flowControlWindowStart = now;
            flowControlWindowRecords = 0;
            flowControlWindowBytes = 0;
        }
        flowControlWindowRecords += recordSize;
        flowControlWindowBytes += byteSize;
        long elapsed = now - flowControlWindowStart;

        long sleepTime = 0;
        if (isChannelRecordSpeedLimit) {
            long allowedRecords = elapsed * this.recordSpeed / 1000;
            if (flowControlWindowRecords > allowedRecords) {
                sleepTime = Math.max(sleepTime,
                        (flowControlWindowRecords - allowedRecords) * 1000 / this.recordSpeed);
            }
        }
        if (isChannelByteSpeedLimit) {
            long allowedBytes = elapsed * this.byteSpeed / 1000;
            if (flowControlWindowBytes > allowedBytes) {
                sleepTime = Math.max(sleepTime,
                        (flowControlWindowBytes - allowedBytes) * 1000 / this.byteSpeed);
            }
        }
        if (sleepTime > 0) {
            if (sleepTime > FLOW_CONTROL_MAX_SLEEP_MS) {
                sleepTime = FLOW_CONTROL_MAX_SLEEP_MS;
            }
            try {
                Thread.sleep(sleepTime);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void statPull(long recordSize, long byteSize) {
        currentCommunication.increaseCounter(
                CommunicationTool.WRITE_RECEIVED_RECORDS, recordSize);
        currentCommunication.increaseCounter(
                CommunicationTool.WRITE_RECEIVED_BYTES, byteSize);
    }

}
