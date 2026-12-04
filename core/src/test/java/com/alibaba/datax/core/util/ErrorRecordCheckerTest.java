package com.alibaba.datax.core.util;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.statistics.communication.Communication;
import com.alibaba.datax.core.statistics.communication.CommunicationTool;
import com.alibaba.datax.core.util.container.CoreConstant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * 脏数据阈值（条数/百分比）决定作业是否允许"带伤"跑完，
 * 这里覆盖两条阈值语义及 recordLimit 优先级更高的规则。
 */
public class ErrorRecordCheckerTest {

    private static Communication communication(long readOk, long readFail, long writeFail) {
        Communication communication = new Communication();
        communication.setLongCounter(CommunicationTool.READ_SUCCEED_RECORDS, readOk);
        communication.setLongCounter(CommunicationTool.READ_FAILED_RECORDS, readFail);
        communication.setLongCounter(CommunicationTool.WRITE_FAILED_RECORDS, writeFail);
        return communication;
    }

    @Test
    @DisplayName("脏数据条数超过限制时抛 PLUGIN_DIRTY_DATA_LIMIT_EXCEED")
    public void testRecordLimitExceeded() {
        ErrorRecordChecker checker = new ErrorRecordChecker(2L, null);
        checker.checkRecordLimit(communication(100, 2, 0));

        DataXException e = assertThrows(DataXException.class,
                () -> checker.checkRecordLimit(communication(100, 2, 1)));
        assertEquals(FrameworkErrorCode.PLUGIN_DIRTY_DATA_LIMIT_EXCEED, e.getErrorCode());
    }

    @Test
    @DisplayName("脏数据百分比超过限制时抛 PLUGIN_DIRTY_DATA_LIMIT_EXCEED")
    public void testPercentageLimitExceeded() {
        ErrorRecordChecker checker = new ErrorRecordChecker(null, 0.1d);
        // 100 条读成功 + 1 条读失败 = 101 条总读取，1/101 < 10%
        checker.checkPercentageLimit(communication(100, 1, 0));

        DataXException e = assertThrows(DataXException.class,
                () -> checker.checkPercentageLimit(communication(5, 1, 0)));
        assertEquals(FrameworkErrorCode.PLUGIN_DIRTY_DATA_LIMIT_EXCEED, e.getErrorCode());
    }

    @Test
    @DisplayName("没有任何读取记录时百分比校验不触发")
    public void testPercentageWithNoRecords() {
        ErrorRecordChecker checker = new ErrorRecordChecker(null, 0.0d);
        checker.checkPercentageLimit(new Communication());
    }

    @Test
    @DisplayName("同时配置时以脏数据条数为准")
    public void testRecordLimitTakesPrecedence() {
        ErrorRecordChecker checker = new ErrorRecordChecker(10L, 0.0d);
        // 百分比为 0 本应拦截，但配置了 recordLimit 后百分比被忽略
        checker.checkPercentageLimit(communication(1, 1, 0));
        checker.checkRecordLimit(communication(1, 1, 0));
    }

    @Test
    @DisplayName("阈值配置非法时构造失败")
    public void testInvalidConfiguration() {
        assertThrows(IllegalArgumentException.class, () -> new ErrorRecordChecker(-1L, null));
        assertThrows(IllegalArgumentException.class, () -> new ErrorRecordChecker(null, -0.1d));
        assertThrows(IllegalArgumentException.class, () -> new ErrorRecordChecker(null, 1.1d));
    }

    @Test
    @DisplayName("从 job.setting.errorLimit 读取阈值")
    public void testFromConfiguration() {
        Configuration configuration = Configuration.from(
                "{\"job\": {\"setting\": {\"errorLimit\": {\"record\": 5}}}}");
        assertEquals(Integer.valueOf(5),
                configuration.getInt(CoreConstant.DATAX_JOB_SETTING_ERRORLIMIT_RECORD));

        ErrorRecordChecker checker = new ErrorRecordChecker(configuration);
        checker.checkRecordLimit(communication(10, 5, 0));
        assertThrows(DataXException.class, () -> checker.checkRecordLimit(communication(10, 6, 0)));
    }
}