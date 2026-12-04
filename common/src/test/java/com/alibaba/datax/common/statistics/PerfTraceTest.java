package com.alibaba.datax.common.statistics;

import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * PerfTrace/PerfRecord 负责任务各阶段的耗时与吞吐统计，最终汇总到日志里。
 * PerfTrace 是 JVM 级单例，因此本测试类统一在 @BeforeAll 中完成初始化，
 * 避免依赖测试执行顺序。
 */
public class PerfTraceTest {

    private static PerfTrace trace;

    @BeforeAll
    public static void initTrace() {
        trace = PerfTrace.getInstance(true, 1024L, 0, true);
    }

    @Test
    @DisplayName("单例初始化后能识别 job 维度并处于开启状态")
    public void testSingletonState() {
        assertTrue(trace.isEnable());
        assertTrue(trace.isJob());
        assertEquals(1024L, trace.getInstId());
        assertEquals(1024L, PerfTrace.getInstance().getInstId());
    }

    @Test
    @DisplayName("unitTime/unitSize 输出人类可读的耗时与容量")
    public void testUnitFormat() {
        assertTrue(PerfTrace.unitTime(0L).endsWith("s"));
        assertEquals("1.000s", PerfTrace.unitTime(1000000000L));
        assertTrue(PerfTrace.unitTime(1500L, TimeUnit.MILLISECONDS).startsWith("1.5"));
        assertTrue(PerfTrace.unitSize(500).endsWith("B"));
        assertTrue(PerfTrace.unitSize(1500).endsWith("K"));
        assertTrue(PerfTrace.unitSize(1500000).endsWith("M"));
        assertTrue(PerfTrace.unitSize(1500000000L).endsWith("G"));
    }

    @Test
    @DisplayName("PerfRecord 记录阶段耗时与读写条数/字节数")
    public void testPerfRecordLifecycle() {
        PerfRecord record = new PerfRecord(1, 2, PerfRecord.PHASE.READ_TASK_DATA);
        record.addCount(100L);
        record.addSize(2048L);
        record.start();
        record.end();

        assertEquals(PerfRecord.PHASE.READ_TASK_DATA, record.getPhase());
        assertEquals(1, record.getTaskGroupId());
        assertEquals(2, record.getTaskId());
        assertEquals(PerfRecord.ACTION.end, record.getAction());
        assertTrue(record.getElapsedTimeInNs() >= 0);
        assertEquals(100L, record.getCount());
        assertEquals(2048L, record.getSize());
        assertEquals(1024L, record.getInstId());
    }

    @Test
    @DisplayName("PerfRecord 可按耗时排序，copy 保留统计值")
    public void testPerfRecordCompareAndCopy() {
        PerfRecord fast = new PerfRecord(1, 1, PerfRecord.PHASE.READ_TASK_INIT);
        fast.start();
        fast.end(1000L);
        PerfRecord slow = new PerfRecord(1, 2, PerfRecord.PHASE.READ_TASK_INIT);
        slow.start();
        slow.end(2000L);

        assertTrue(slow.compareTo(fast) > 0);
        assertTrue(fast.compareTo(slow) < 0);
        assertEquals(0, fast.compareTo(fast.copy()));
        assertTrue(fast.copy().getElapsedTimeInNs() > 0);
    }

    @Test
    @DisplayName("addPerfRecord 记录了已结束的统计，汇总信息可输出")
    public void testTraceSummary() {
        PerfRecord.addPerfRecord(5, 6, PerfRecord.PHASE.WRITE_TASK_DATA, System.currentTimeMillis(), 3000L);
        assertTrue(!trace.getTotalEndReport().isEmpty());
        assertTrue(trace.getPerfRecordMaps4print().containsKey(PerfRecord.PHASE.WRITE_TASK_DATA));

        String summary = trace.summarizeNoException();
        assertTrue(summary.contains("total summarize info"));
        assertTrue(summary.contains("WRITE_TASK_DATA"));
    }

    @Test
    @DisplayName("任务详情中会去掉 URL 的 query 参数")
    public void testAddTaskDetails() {
        trace.addTaskDetails(7, "select * from t where id=?");
        assertEquals("select * from t where id=", trace.getTaskDetails().get(7));

        trace.addTaskDetails(8, "select 1");
        assertEquals("select 1", trace.getTaskDetails().get(8));
    }

    @Test
    @DisplayName("setJobInfo 记录作业信息，空配置不会抛异常")
    public void testSetJobInfo() {
        trace.setBatchSize(1024);
        trace.setJobInfo(Configuration.from("{\"cluster\": \"test-cluster\"}"), true, 3);
        assertEquals("test-cluster", trace.getJobInfo().getString("cluster"));
    }
}