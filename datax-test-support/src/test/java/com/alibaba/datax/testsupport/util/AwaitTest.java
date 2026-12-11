package com.alibaba.datax.testsupport.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Await 自身的单元测试。 */
@DisplayName("Await")
class AwaitTest {

    @Test
    @DisplayName("until：条件满足即返回")
    void untilSucceeds() {
        final AtomicInteger attempts = new AtomicInteger();
        Await.until("三次后就绪", 2000L, 10L, () -> attempts.incrementAndGet() >= 3);
        assertEquals(3, attempts.get());
    }

    @Test
    @DisplayName("until：探测异常视为未就绪，超时带最后观测")
    void untilTimeoutCarriesDiagnostics() {
        AssertionError error = assertThrows(AssertionError.class,
                () -> Await.until("永远失败", 100L, 10L, () -> {
                    throw new IllegalStateException("conn refused");
                }));
        assertTrue(error.getMessage().contains("永远失败"));
        assertTrue(error.getMessage().contains("conn refused"), error.getMessage());
    }

    @Test
    @DisplayName("until：diagnostics 提供最终现场")
    void untilUsesDiagnosticsSupplier() {
        AssertionError error = assertThrows(AssertionError.class,
                () -> Await.until("等待行数", 80L, 10L, () -> false, () -> "actual=0"));
        assertTrue(error.getMessage().contains("actual=0"), error.getMessage());
    }

    @Test
    @DisplayName("untilEquals：值相等即返回，超时带 expected/actual")
    void untilEqualsWorks() {
        final AtomicInteger value = new AtomicInteger();
        Await.untilEquals("行数到 5", 2000L, 10L, 5, () -> value.incrementAndGet());
        assertEquals(5, value.get());

        AssertionError error = assertThrows(AssertionError.class,
                () -> Await.untilEquals("行数到 9", 80L, 10L, 9, () -> 0));
        assertTrue(error.getMessage().contains("expected=9"), error.getMessage());
        assertTrue(error.getMessage().contains("actual=0"), error.getMessage());
    }
}