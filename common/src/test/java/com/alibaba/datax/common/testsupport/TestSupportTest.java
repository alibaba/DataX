package com.alibaba.datax.common.testsupport;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Await 与 ResetStaticsExtension 自身的单元测试。 */
@DisplayName("testsupport 公共设施")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class TestSupportTest {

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

    // ===== ResetStaticsExtension =====

    /** 模拟 DataX 工具类的可变静态字段。 */
    static class StaticHolder {
        static String DATABASE_TYPE = "mysql";
        static final String IMMUTABLE = "keep";
    }

    @RegisterExtension
    static ResetStaticsExtension reset = ResetStaticsExtension.of(StaticHolder.class);

    @Test
    @Order(1)
    @DisplayName("静态字段用例内修改，用例后被还原（顺序 1：先改）")
    void mutateStaticsA() {
        assertEquals("mysql", StaticHolder.DATABASE_TYPE);
        StaticHolder.DATABASE_TYPE = "oracle";
    }

    @Test
    @Order(2)
    @DisplayName("静态字段用例内修改，用例后被还原（顺序 2：验证已还原）")
    void mutateStaticsB() {
        // 若扩展未生效，这里会读到上一个用例写入的 oracle
        assertEquals("mysql", StaticHolder.DATABASE_TYPE);
        StaticHolder.DATABASE_TYPE = "postgresql";
        assertEquals("keep", StaticHolder.IMMUTABLE);
    }
}