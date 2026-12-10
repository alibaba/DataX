package com.alibaba.datax.common.testsupport;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** ResetStaticsExtension 自身的单元测试。 */
@DisplayName("ResetStaticsExtension")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class TestSupportTest {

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