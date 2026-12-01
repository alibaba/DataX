package com.alibaba.datax.common.element;

import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 溢出校验保护的是"数值落库失真"这类静默错误，覆盖 Long 与 Double 的边界值。
 */
public class OverFlowUtilTest {

    @Test
    @DisplayName("Long 边界内的值不溢出")
    public void testLongNotOverflow() {
        assertFalse(OverFlowUtil.isLongOverflow(BigInteger.ZERO));
        assertFalse(OverFlowUtil.isLongOverflow(BigInteger.valueOf(Long.MAX_VALUE)));
        assertFalse(OverFlowUtil.isLongOverflow(BigInteger.valueOf(Long.MIN_VALUE)));
        OverFlowUtil.validateLongNotOverFlow(BigInteger.valueOf(Long.MAX_VALUE));
    }

    @Test
    @DisplayName("超出 Long 边界抛 CONVERT_OVER_FLOW")
    public void testLongOverflow() {
        BigInteger tooBig = BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE);
        BigInteger tooSmall = BigInteger.valueOf(Long.MIN_VALUE).subtract(BigInteger.ONE);
        assertTrue(OverFlowUtil.isLongOverflow(tooBig));
        assertTrue(OverFlowUtil.isLongOverflow(tooSmall));

        DataXException e = assertThrows(DataXException.class,
                () -> OverFlowUtil.validateLongNotOverFlow(tooBig));
        assertEquals(CommonErrorCode.CONVERT_OVER_FLOW, e.getErrorCode());
    }

    @Test
    @DisplayName("Double 溢出判断与 0 的特殊处理")
    public void testDoubleOverflow() {
        assertFalse(OverFlowUtil.isDoubleOverFlow(BigDecimal.ZERO));
        assertFalse(OverFlowUtil.isDoubleOverFlow(new BigDecimal("1.5")));
        assertFalse(OverFlowUtil.isDoubleOverFlow(new BigDecimal("-1.5")));
        assertFalse(OverFlowUtil.isDoubleOverFlow(new BigDecimal(String.valueOf(Double.MAX_VALUE))));

        assertTrue(OverFlowUtil.isDoubleOverFlow(new BigDecimal("1E+400")));
        assertTrue(OverFlowUtil.isDoubleOverFlow(new BigDecimal("-1E+400")));
        // 比 Double.MIN_VALUE 还小（更接近 0）的非 0 值同样视为溢出
        assertTrue(OverFlowUtil.isDoubleOverFlow(new BigDecimal("1E-400")));
    }

    @Test
    @DisplayName("Double 溢出时抛 CONVERT_OVER_FLOW")
    public void testValidateDoubleNotOverflow() {
        DataXException e = assertThrows(DataXException.class,
                () -> OverFlowUtil.validateDoubleNotOverFlow(new BigDecimal("1E+400")));
        assertEquals(CommonErrorCode.CONVERT_OVER_FLOW, e.getErrorCode());
        OverFlowUtil.validateDoubleNotOverFlow(new BigDecimal("1.0"));
    }
}