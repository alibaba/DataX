package com.alibaba.datax.core.statistics.communication;

import com.alibaba.datax.dataxservice.face.domain.enums.State;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CommunicationTool 把原始 counter 加工成对外汇报的指标（成功/失败/速率/进度），
 * 这些数值直接出现在 DataX 的运行日志里，用户据此判断同步是否正常。
 */
public class CommunicationToolTest {

    private static Communication communication(long readOk, long readFail, long writeOk, long writeFail) {
        Communication communication = new Communication();
        communication.setLongCounter(CommunicationTool.READ_SUCCEED_RECORDS, readOk);
        communication.setLongCounter(CommunicationTool.READ_FAILED_RECORDS, readFail);
        communication.setLongCounter(CommunicationTool.READ_SUCCEED_BYTES, readOk * 10);
        communication.setLongCounter(CommunicationTool.READ_FAILED_BYTES, readFail * 10);
        communication.setLongCounter(CommunicationTool.WRITE_RECEIVED_RECORDS, writeOk);
        communication.setLongCounter(CommunicationTool.WRITE_FAILED_RECORDS, writeFail);
        communication.setLongCounter(CommunicationTool.WRITE_RECEIVED_BYTES, writeOk * 10);
        communication.setLongCounter(CommunicationTool.WRITE_FAILED_BYTES, writeFail * 10);
        return communication;
    }

    @Test
    @DisplayName("读取总量 = 成功 + 失败；错误量 = 读失败 + 写失败")
    public void testTotalMetrics() {
        Communication communication = communication(100, 5, 98, 2);
        assertEquals(105L, CommunicationTool.getTotalReadRecords(communication));
        assertEquals(1050L, CommunicationTool.getTotalReadBytes(communication));
        assertEquals(7L, CommunicationTool.getTotalErrorRecords(communication));
        assertEquals(70L, CommunicationTool.getTotalErrorBytes(communication));
    }

    @Test
    @DisplayName("写入成功量 = 接收量 - 失败量")
    public void testWriteSucceedMetrics() {
        Communication communication = communication(100, 0, 100, 4);
        assertEquals(96L, CommunicationTool.getWriteSucceedRecords(communication));
        assertEquals(960L, CommunicationTool.getWriteSucceedBytes(communication));
    }

    @Test
    @DisplayName("getReportCommunication 计算总读取量、速率与进度百分比")
    public void testGetReportCommunication() {
        Communication old = communication(10, 0, 10, 0);
        old.setTimestamp(System.currentTimeMillis() - 2000);

        Communication now = communication(30, 0, 30, 0);
        now.setTimestamp(System.currentTimeMillis());
        now.setLongCounter(CommunicationTool.STAGE, 1L);

        Communication report = CommunicationTool.getReportCommunication(now, old, 4);
        assertSame(now, report);
        assertEquals(30L, CommunicationTool.getTotalReadRecords(report));
        assertEquals(300L, CommunicationTool.getTotalReadBytes(report));
        assertEquals(30L, CommunicationTool.getWriteSucceedRecords(report));
        assertEquals(0L, CommunicationTool.getTotalErrorRecords(report));
        // stage 1 / totalStage 4 = 25%
        assertEquals(0.25d, report.getDoubleCounter(CommunicationTool.PERCENTAGE), 0.0001d);
        assertTrue(report.getLongCounter(CommunicationTool.RECORD_SPEED) >= 0);
        assertTrue(report.getLongCounter(CommunicationTool.BYTE_SPEED) >= 0);
    }

    @Test
    @DisplayName("上一轮的异常会被带到本轮汇报中")
    public void testThrowablePropagated() {
        Communication old = new Communication();
        old.setThrowable(new RuntimeException("boom"));
        Communication now = new Communication();
        now.setTimestamp(System.currentTimeMillis());

        Communication report = CommunicationTool.getReportCommunication(now, old, 1);
        assertEquals("boom", report.getThrowableMessage());
    }

    @Test
    @DisplayName("汇报入参不能为 null")
    public void testNullArguments() {
        assertThrows(IllegalArgumentException.class,
                () -> CommunicationTool.getReportCommunication(null, new Communication(), 1));
        assertThrows(IllegalArgumentException.class,
                () -> CommunicationTool.getReportCommunication(new Communication(), null, 1));
    }

    @Test
    @DisplayName("Stringify 快照包含总量、速率、错误与进度")
    public void testStringifySnapshot() {
        Communication communication = communication(10, 1, 10, 0);
        communication.setState(State.RUNNING);
        communication.setLongCounter(CommunicationTool.TOTAL_READ_RECORDS,
                CommunicationTool.getTotalReadRecords(communication));

        String snapshot = CommunicationTool.Stringify.getSnapshot(communication);
        assertTrue(snapshot.contains("Total "), snapshot);
        assertTrue(snapshot.contains("Speed "), snapshot);
        assertTrue(snapshot.contains("Error "), snapshot);
        assertTrue(snapshot.contains("records/s"), snapshot);
        assertTrue(snapshot.contains("Percentage "), snapshot);
    }

    @Test
    @DisplayName("Jsonify 快照包含全部关键指标")
    public void testJsonifySnapshot() {
        Communication communication = communication(10, 1, 9, 1);
        communication.setLongCounter(CommunicationTool.TOTAL_READ_RECORDS, 11L);
        communication.setLongCounter(CommunicationTool.STAGE, 2L);

        String json = CommunicationTool.Jsonify.getSnapshot(communication);
        assertTrue(json.contains("totalRecords"), json);
        assertTrue(json.contains("totalBytes"), json);
        assertTrue(json.contains("speedBytes"), json);
        assertTrue(json.contains("stage"), json);
        assertTrue(json.contains("errorRecords"), json);
        assertTrue(json.contains("waitReaderTime"), json);
        assertTrue(json.contains("percentage"), json);
    }
}