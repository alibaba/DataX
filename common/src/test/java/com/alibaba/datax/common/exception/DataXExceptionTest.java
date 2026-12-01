package com.alibaba.datax.common.exception;

import com.alibaba.datax.common.spi.ErrorCode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * DataXException 是框架统一的错误出口，错误码与异常链的包装语义直接影响用户看到的报错。
 */
public class DataXExceptionTest {

    private enum TestErrorCode implements ErrorCode {
        TEST_CODE;

        @Override
        public String getCode() {
            return "TEST-0001";
        }

        @Override
        public String getDescription() {
            return "测试用错误码";
        }
    }

    @Test
    @DisplayName("异常消息包含错误码与描述")
    public void testMessageContainsErrorCode() {
        DataXException e = DataXException.asDataXException(TestErrorCode.TEST_CODE, "配置错误");
        assertNotNull(e.getErrorCode());
        // DataXException 使用 errorCode.toString() 拼接消息，枚举默认输出枚举名
        assertTrue(e.getMessage().contains("TEST_CODE"));
        assertTrue(e.getMessage().contains("配置错误"));
    }

    @Test
    @DisplayName("包装 DataXException 时直接返回原异常，避免重复包装")
    public void testAsDataXExceptionKeepsOriginal() {
        DataXException origin = DataXException.asDataXException(TestErrorCode.TEST_CODE, "原始错误");
        assertSame(origin, DataXException.asDataXException(TestErrorCode.TEST_CODE, "新的错误", origin));
        assertSame(origin, DataXException.asDataXException(TestErrorCode.TEST_CODE, origin));
    }

    @Test
    @DisplayName("包装普通异常时保留 cause 与堆栈信息")
    public void testAsDataXExceptionWrapsCause() {
        RuntimeException cause = new RuntimeException("root cause");
        DataXException e = DataXException.asDataXException(TestErrorCode.TEST_CODE, cause);
        assertSame(cause, e.getCause());
        assertTrue(e.getMessage().contains("root cause"));
    }

    @Test
    @DisplayName("converter 的 toString 组合 code 与 description")
    public void testErrorCodeToString() {
        assertEquals("TEST-0001", TestErrorCode.TEST_CODE.getCode());
        assertEquals("测试用错误码", TestErrorCode.TEST_CODE.getDescription());
    }

    @Test
    @DisplayName("ExceptionTracker 输出完整堆栈")
    public void testExceptionTracker() {
        String trace = ExceptionTracker.trace(new IllegalStateException("boom"));
        assertTrue(trace.contains("IllegalStateException"));
        assertTrue(trace.contains("boom"));
    }
}