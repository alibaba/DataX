package com.alibaba.datax.plugin.reader.mysqlbinlogreader.runtime;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.BinlogReaderConfig;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.ConnectionValidator;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.Constant;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.util.BinlogPosition;
import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.network.SSLMode;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.CONNECT_ERROR;
import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.EVENT_DESERIALIZE_ERROR;
import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.RETRY_EXHAUSTED;

/**
 * BinaryLogClient 装配与重连（技术方案 §2/§3.4）。
 * 重连只以已提交入队事务的终点位点为起点；未提交缓冲丢弃重来。
 * keepAlive 关闭——重连节奏完全由本类控制，避免与窗口判定混淆。
 */
public final class BinlogClientHolder {

    private static final Logger LOG = LoggerFactory.getLogger(BinlogClientHolder.class);

    private final BinlogReaderConfig.ConnSpec spec;
    private final BinlogReaderConfig config;
    private final ConnectionValidator.Probe probe;
    private final BinlogEventProcessor processor;
    private final AtomicBoolean shutdown = new AtomicBoolean(false);

    private volatile BinaryLogClient client;
    private Thread readerThread;
    /** 时间戳起点定位出的目标文件（Task.init 设置）；重连未提交时复用，避免重新全量扫描。 */
    private volatile String timestampStartFile;

    public BinlogClientHolder(BinlogReaderConfig.ConnSpec spec, BinlogReaderConfig config,
                              ConnectionValidator.Probe probe, BinlogEventProcessor processor) {
        this.spec = spec;
        this.config = config;
        this.probe = probe;
        this.processor = processor;
    }

    public void setTimestampStartFile(String file) {
        this.timestampStartFile = file;
    }

    /** 阻塞运行直到 END/ERROR/主动停止；断连按 maxRetries 指数退避重连。 */
    public void run() {
        int attempt = 0;
        long backoffMillis = 1000L;
        while (!shutdown.get() && !processor.isStopped()) {
            BinaryLogClient c = buildClient();
            client = c;
            try {
                c.connect(); // blocking=true：读循环占住本线程
                // connect 正常返回 = 服务端流结束或 disconnect
                if (processor.isStopped() || shutdown.get()) {
                    return;
                }
                LOG.warn("connection[{}] binlog 连接被关闭，准备重连.", spec.getIndex());
            } catch (Exception e) {
                if (shutdown.get() || processor.isStopped()) {
                    return;
                }
                attempt++;
                if (attempt > config.getMaxRetries()) {
                    throw DataXException.asDataXException(RETRY_EXHAUSTED, String.format(
                            "connection[%d] 断连重试 %d 次耗尽，最后错误：%s",
                            spec.getIndex(), config.getMaxRetries(), e.getMessage()), e);
                }
                LOG.warn("connection[{}] 连接异常（第 {} 次重试，{}ms 后）：{}",
                        spec.getIndex(), attempt, backoffMillis, e.getMessage());
                sleep(backoffMillis);
                backoffMillis *= 2;
                continue;
            }
            // 正常路径的重连也计入退避但不消耗 attempt（成功连接后重置）
            attempt = 0;
            backoffMillis = 1000L;
        }
    }

    private BinaryLogClient buildClient() {
        BinaryLogClient c = new BinaryLogClient(probe.host, probe.port, spec.getUsername(), spec.getPassword());
        c.setServerId(probe.serverId);
        c.setSSLMode(SSLMode.DISABLED);
        c.setKeepAlive(false);
        c.setConnectTimeout(config.getConnectTimeoutSeconds() * 1000L);
        c.setHeartbeatInterval(config.getConnectTimeoutSeconds() * 1000L / 2);

        EventDeserializer deserializer = new EventDeserializer();
        deserializer.setCompatibilityMode(
                EventDeserializer.CompatibilityMode.CHAR_AND_BINARY_AS_BYTE_ARRAY,
                EventDeserializer.CompatibilityMode.DATE_AND_TIME_AS_LONG_MICRO);
        c.setEventDeserializer(deserializer);

        // 起点：重连用已提交位点，首连用配置起点
        BinlogPosition resume = processor.getCommittedPosition();
        if (resume != null) {
            if (probe.gtidMode && !resume.getGtidSet().isEmpty()) {
                c.setGtidSet(resume.getGtidSet());
                c.setGtidSetFallbackToPurged(false);
            } else {
                c.setBinlogFilename(resume.getBinlogFile());
                c.setBinlogPosition(resume.getBinlogPosition());
            }
        } else {
            switch (spec.getStartKind()) {
                case GTID:
                    c.setGtidSet(spec.getStartGtidSet());
                    c.setGtidSetFallbackToPurged(false);
                    break;
                case FILE_POS:
                    c.setBinlogFilename(spec.getStartBinlogFile());
                    c.setBinlogPosition(spec.getStartBinlogPosition());
                    break;
                case TIMESTAMP:
                    // 使用 Task.init 定位出的目标文件（未定位时兜底最早文件），文件内 ts<start 由处理器跳过
                    c.setBinlogFilename(timestampStartFile != null ? timestampStartFile : probe.earliestBinlogFile);
                    c.setBinlogPosition(Constant.MIN_BINLOG_POSITION);
                    break;
                case LATEST:
                default:
                    c.setBinlogFilename(probe.latestPosition.getBinlogFile());
                    c.setBinlogPosition(probe.latestPosition.getBinlogPosition());
                    break;
            }
        }

        c.registerEventListener(processor::onEvent);
        c.registerLifecycleListener(new BinaryLogClient.LifecycleListener() {
            @Override
            public void onConnect(BinaryLogClient client) {
                LOG.info("connection[{}] 已连接 {}:{}（serverId={}）.",
                        spec.getIndex(), probe.host, probe.port, probe.serverId);
            }

            @Override
            public void onCommunicationFailure(BinaryLogClient client, Exception ex) {
                if (!shutdown.get()) {
                    LOG.warn("connection[{}] 通信异常：{}", spec.getIndex(), ex.getMessage());
                }
            }

            @Override
            public void onEventDeserializationFailure(BinaryLogClient client, Exception ex) {
                processor.onDeserializationFailure(ex);
            }

            @Override
            public void onDisconnect(BinaryLogClient client) {
                LOG.info("connection[{}] 已断开.", spec.getIndex());
            }
        });
        return c;
    }

    /** Task.destroy / kill：主动断开，读线程退出。 */
    public void shutdown() {
        shutdown.set(true);
        processor.stop();
        BinaryLogClient c = client;
        if (c != null) {
            try {
                c.disconnect();
            } catch (Exception e) {
                LOG.warn("connection[{}] disconnect 异常：{}", spec.getIndex(), e.getMessage());
            }
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}