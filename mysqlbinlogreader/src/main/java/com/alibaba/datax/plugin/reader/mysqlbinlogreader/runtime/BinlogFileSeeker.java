package com.alibaba.datax.plugin.reader.mysqlbinlogreader.runtime;

import com.alibaba.datax.common.exception.DataXException;
import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.network.SSLMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.POSITION_ERROR;

/**
 * 时间戳起点 → binlog 文件定位（dump 前执行，避免从最早保留文件全量拉取浪费带宽）。
 *
 * <p>两种模式（seekMode）：
 * <ul>
 * <li>binary（默认）：对 SHOW BINARY LOGS 文件清单二分，探测次数 O(log N)。
 *     依赖 index 与磁盘一致；探测失败即报错并提示改用 reverse。</li>
 * <li>reverse：从最新文件向旧逐个探测，O(N)。单文件探测失败（硬删 binlog / index 残留）
 *     跳过继续，容忍 index 不一致。</li>
 * </ul>
 *
 * <p>探测 = 一次短 dump 连接：从文件 pos=4 读首个 FORMAT_DESCRIPTION 事件的 ts（文件创建时间，毫秒）。
 *
 * <p>定位规则：取「首事件 ts &lt; start 的最后一个文件」。binlog ts 为秒粒度，
 * 前一文件的末尾事件可能与后一文件首事件同秒，故用严格小于：
 * 更旧文件的事件 ts 必然 &lt; start（其最大 ts ≤ 目标文件首 ts &lt; start），不会丢 ts == start 的事件。
 * 目标文件内 ts &lt; start 的事务仍由处理器整事务跳过。
 * 全部文件首 ts ≥ start 时取最早文件；最早文件首 ts &gt; start 说明起点前数据已清理（WARN）。
 */
public final class BinlogFileSeeker {

    private static final Logger LOG = LoggerFactory.getLogger(BinlogFileSeeker.class);

    /** 单文件首事件时间戳探测（毫秒）。文件不存在/不可读抛异常。 */
    public interface TimestampProbe {
        long firstEventTimestampMillis(String binlogFile) throws Exception;
    }

    public static final class SeekResult {
        private final String binlogFile;
        private final boolean startBeforeRetention;
        private final int probeCount;

        SeekResult(String binlogFile, boolean startBeforeRetention, int probeCount) {
            this.binlogFile = binlogFile;
            this.startBeforeRetention = startBeforeRetention;
            this.probeCount = probeCount;
        }

        public String getBinlogFile() { return binlogFile; }
        /** start 早于全部可用文件的首事件：起点前数据已清理。 */
        public boolean isStartBeforeRetention() { return startBeforeRetention; }
        public int getProbeCount() { return probeCount; }
    }

    private BinlogFileSeeker() {
    }

    public static SeekResult seek(List<String> files, long startMillis, boolean reverse, TimestampProbe probe) {
        if (files == null || files.isEmpty()) {
            throw DataXException.asDataXException(POSITION_ERROR, "binlog 文件清单为空，无法定位时间起点.");
        }
        return reverse ? seekReverse(files, startMillis, probe) : seekBinary(files, startMillis, probe);
    }

    // ── 二分（默认）：最后一个首 ts < start 的文件 ─────────────────

    private static SeekResult seekBinary(List<String> files, long startMillis, TimestampProbe probe) {
        int n = files.size();
        int probes = 0;
        int lo = 0, hi = n - 1, ans = -1;
        long firstFileTs = -1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            long ts;
            try {
                ts = probe.firstEventTimestampMillis(files.get(mid));
                probes++;
            } catch (Exception e) {
                throw DataXException.asDataXException(POSITION_ERROR, String.format(
                        "二分定位探测 binlog 文件 [%s] 失败：%s. 若实例存在硬删 binlog 文件 / index 与磁盘不一致，"
                                + "可配置 seekMode=reverse 改用倒序定位.", files.get(mid), e.getMessage()), e);
            }
            if (mid == 0) {
                firstFileTs = ts;
            }
            if (ts < startMillis) {
                ans = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        if (ans < 0) {
            // 全部文件首 ts >= start：取最早文件；首 ts > start 说明起点前数据已清理
            if (firstFileTs < 0) {
                try {
                    firstFileTs = probe.firstEventTimestampMillis(files.get(0));
                    probes++;
                } catch (Exception e) {
                    throw DataXException.asDataXException(POSITION_ERROR, String.format(
                            "二分定位探测最早 binlog 文件 [%s] 失败：%s.", files.get(0), e.getMessage()), e);
                }
            }
            return new SeekResult(files.get(0), firstFileTs > startMillis, probes);
        }
        return new SeekResult(files.get(ans), false, probes);
    }

    // ── 倒序（容忍 index 不一致）：从最新向旧，首个首 ts < start ────

    private static SeekResult seekReverse(List<String> files, long startMillis, TimestampProbe probe) {
        int n = files.size();
        int probes = 0;
        String oldestGood = null;
        long oldestGoodTs = -1;
        for (int i = n - 1; i >= 0; i--) {
            long ts;
            try {
                ts = probe.firstEventTimestampMillis(files.get(i));
                probes++;
            } catch (Exception e) {
                LOG.warn("倒序定位探测 [{}] 失败（可能已被硬删/index 残留），跳过：{}", files.get(i), e.getMessage());
                continue;
            }
            oldestGood = files.get(i);
            oldestGoodTs = ts;
            if (ts < startMillis) {
                return new SeekResult(files.get(i), false, probes);
            }
        }
        if (oldestGood != null) {
            return new SeekResult(oldestGood, oldestGoodTs > startMillis, probes);
        }
        throw DataXException.asDataXException(POSITION_ERROR,
                "倒序定位全部 binlog 文件探测失败（index 与磁盘严重不一致），无法定位时间起点.");
    }

    // ── 真实探测：短 dump 连接读文件首事件 ─────────────────────────

    /**
     * 基于 BinaryLogClient 的探测实现：connect(file, pos=4) → 首个 ts&gt;0 事件 → disconnect。
     * 复用主 dump 的 serverId（定位发生在主 dump 建连之前，串行无冲突）。
     */
    public static TimestampProbe clientProbe(final String host, final int port, final String username,
                                             final String password, final long serverId, final long timeoutMillis) {
        return new TimestampProbe() {
            @Override
            public long firstEventTimestampMillis(String binlogFile) throws Exception {
                final BinaryLogClient client = new BinaryLogClient(host, port, username, password);
                client.setServerId(serverId);
                client.setSSLMode(SSLMode.DISABLED);
                client.setKeepAlive(false);
                client.setConnectTimeout(timeoutMillis);
                client.setBinlogFilename(binlogFile);
                client.setBinlogPosition(4L);

                final AtomicLong ts = new AtomicLong(-1L);
                final AtomicReference<Exception> error = new AtomicReference<Exception>();
                final CountDownLatch done = new CountDownLatch(1);
                client.registerEventListener(event -> {
                    if (ts.get() < 0 && event.getHeader() instanceof EventHeaderV4) {
                        long t = ((EventHeaderV4) event.getHeader()).getTimestamp();
                        if (t > 0) {
                            ts.set(t);
                            done.countDown();
                        }
                    }
                });
                client.registerLifecycleListener(new BinaryLogClient.LifecycleListener() {
                    @Override public void onConnect(BinaryLogClient c) { }
                    @Override public void onCommunicationFailure(BinaryLogClient c, Exception ex) {
                        error.compareAndSet(null, ex);
                        done.countDown();
                    }
                    @Override public void onEventDeserializationFailure(BinaryLogClient c, Exception ex) {
                        error.compareAndSet(null, ex);
                        done.countDown();
                    }
                    @Override public void onDisconnect(BinaryLogClient c) {
                        done.countDown();
                    }
                });
                try {
                    client.connect(timeoutMillis);
                    if (!done.await(timeoutMillis * 2, TimeUnit.MILLISECONDS)) {
                        throw new java.io.IOException("探测 binlog 文件 [" + binlogFile + "] 首事件超时.");
                    }
                    if (error.get() != null) {
                        throw error.get();
                    }
                    if (ts.get() < 0) {
                        throw new java.io.IOException("探测 binlog 文件 [" + binlogFile + "] 未读到带时间戳的首事件.");
                    }
                    return ts.get();
                } finally {
                    try {
                        client.disconnect();
                    } catch (Exception ignore) {
                        // 探测连接收尾失败不影响定位结果
                    }
                }
            }
        };
    }
}