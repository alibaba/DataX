package com.alibaba.datax.plugin.reader.mysqlbinlogreader.runtime;

import com.alibaba.datax.common.exception.DataXException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 时间戳→文件定位：二分/倒序、同秒边界、index 不一致容忍、探测次数。 */
public class BinlogFileSeekerTest {

    private static List<String> files(int n) {
        List<String> f = new ArrayList<String>();
        for (int i = 0; i < n; i++) {
            f.add(String.format("binlog.%06d", i + 1));
        }
        return f;
    }

    /** 首 ts = (i+1)*100 的内存探测；missing 集合内的文件抛异常。 */
    private static BinlogFileSeeker.TimestampProbe probe(final List<String> files, final AtomicInteger count,
                                                         final String... missing) {
        final Map<String, Long> ts = new HashMap<String, Long>();
        for (int i = 0; i < files.size(); i++) {
            ts.put(files.get(i), (i + 1) * 100L);
        }
        final List<String> miss = Arrays.asList(missing);
        return file -> {
            count.incrementAndGet();
            if (miss.contains(file)) {
                throw new java.io.IOException("Could not find first log file name in binary log index file");
            }
            return ts.get(file);
        };
    }

    // ── 二分 ──────────────────────────────────────────────────

    @Test
    public void binaryHitsMiddle() {
        List<String> f = files(4); // ts 100,200,300,400
        AtomicInteger c = new AtomicInteger();
        BinlogFileSeeker.SeekResult r = BinlogFileSeeker.seek(f, 250, false, probe(f, c));
        assertEquals("binlog.000002", r.getBinlogFile()); // 最后一个首 ts<250
        assertFalse(r.isStartBeforeRetention());
        assertTrue(c.get() <= 3, "4 文件二分探测应 <=3 次，实际 " + c.get());
    }

    @Test
    public void binaryStrictLessOnEqualBoundary() {
        // start==某文件首 ts 时，取更旧一个文件（前一文件末尾可能同秒含 ts==start 事件）
        List<String> f = files(4);
        AtomicInteger c = new AtomicInteger();
        BinlogFileSeeker.SeekResult r = BinlogFileSeeker.seek(f, 300, false, probe(f, c));
        assertEquals("binlog.000002", r.getBinlogFile());
    }

    @Test
    public void binaryBeforeRetention() {
        List<String> f = files(4);
        AtomicInteger c = new AtomicInteger();
        BinlogFileSeeker.SeekResult r = BinlogFileSeeker.seek(f, 50, false, probe(f, c));
        assertEquals("binlog.000001", r.getBinlogFile());
        assertTrue(r.isStartBeforeRetention());
    }

    @Test
    public void binaryStartEqualsFirstNotBeforeRetention() {
        List<String> f = files(4);
        AtomicInteger c = new AtomicInteger();
        BinlogFileSeeker.SeekResult r = BinlogFileSeeker.seek(f, 100, false, probe(f, c));
        assertEquals("binlog.000001", r.getBinlogFile());
        assertFalse(r.isStartBeforeRetention());
    }

    @Test
    public void binaryAfterAll() {
        List<String> f = files(4);
        AtomicInteger c = new AtomicInteger();
        BinlogFileSeeker.SeekResult r = BinlogFileSeeker.seek(f, 999, false, probe(f, c));
        assertEquals("binlog.000004", r.getBinlogFile());
        assertFalse(r.isStartBeforeRetention());
    }

    @Test
    public void binaryProbeFailureHintsReverse() {
        List<String> f = files(8);
        AtomicInteger c = new AtomicInteger();
        DataXException e = assertThrows(DataXException.class,
                () -> BinlogFileSeeker.seek(f, 250, false, probe(f, c, "binlog.000004")));
        assertTrue(e.getMessage().contains("reverse"), e.getMessage());
    }

    @Test
    public void binaryLargeListProbeCountLog() {
        List<String> f = files(1024);
        AtomicInteger c = new AtomicInteger();
        BinlogFileSeeker.seek(f, 500_000, false, probe(f, c));
        assertTrue(c.get() <= 11, "1024 文件二分应 <=11 次，实际 " + c.get());
    }

    // ── 倒序 ──────────────────────────────────────────────────

    @Test
    public void reverseSkipsMissingNewerFile() {
        List<String> f = files(4);
        AtomicInteger c = new AtomicInteger();
        // binlog.000003 缺失；start=250 → 跳过 4(400),3(fail),命中 2(200)
        BinlogFileSeeker.SeekResult r = BinlogFileSeeker.seek(f, 250, true, probe(f, c, "binlog.000003"));
        assertEquals("binlog.000002", r.getBinlogFile());
        assertFalse(r.isStartBeforeRetention());
    }

    @Test
    public void reverseAllMissingFails() {
        List<String> f = files(3);
        AtomicInteger c = new AtomicInteger();
        DataXException e = assertThrows(DataXException.class,
                () -> BinlogFileSeeker.seek(f, 250, true, probe(f, c, "binlog.000001", "binlog.000002", "binlog.000003")));
        assertTrue(e.getMessage().contains("严重不一致"), e.getMessage());
    }

    @Test
    public void reverseBeforeRetention() {
        List<String> f = files(4);
        AtomicInteger c = new AtomicInteger();
        BinlogFileSeeker.SeekResult r = BinlogFileSeeker.seek(f, 50, true, probe(f, c));
        assertEquals("binlog.000001", r.getBinlogFile());
        assertTrue(r.isStartBeforeRetention());
        assertEquals(4, c.get(), "倒序最坏 O(N)");
    }

    @Test
    public void reverseNearNewestFewProbes() {
        List<String> f = files(1024);
        AtomicInteger c = new AtomicInteger();
        BinlogFileSeeker.SeekResult r = BinlogFileSeeker.seek(f, 1023_500, true, probe(f, c));
        assertEquals("binlog.001024", r.getBinlogFile());
        assertTrue(c.get() <= 2, "起点靠近最新时倒序探测应很少，实际 " + c.get());
    }

    @Test
    public void reverseStrictLessOnEqualBoundary() {
        List<String> f = files(4);
        AtomicInteger c = new AtomicInteger();
        BinlogFileSeeker.SeekResult r = BinlogFileSeeker.seek(f, 300, true, probe(f, c));
        assertEquals("binlog.000002", r.getBinlogFile());
    }

    @Test
    public void emptyFilesFails() {
        assertThrows(DataXException.class,
                () -> BinlogFileSeeker.seek(new ArrayList<String>(), 100, false, probe(files(1), new AtomicInteger())));
    }
}