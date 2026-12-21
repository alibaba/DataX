package com.alibaba.datax.plugin.rdbms.util;

import org.junit.Test;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.Collections;

import static org.junit.Assert.assertEquals;

public class RdbmsRangeSplitWrapTest {
    @Test
    public void skipsEmptyRangesBetweenRepeatedSamplePoints() {
        BigInteger day = BigInteger.valueOf(20210426);
        BigInteger next = BigInteger.valueOf(20210428);
        BigInteger[] points = {day, day, day, next, next, BigInteger.valueOf(20210430)};

        assertEquals(Arrays.asList(
                " (20210426 <= DAY AND DAY < 20210428) ",
                " (20210428 <= DAY AND DAY <= 20210430) "),
                RdbmsRangeSplitWrap.wrapRange(points, "DAY"));
    }

    @Test
    public void keepsClosedRangeWhenAllSamplesAreEqual() {
        String[] points = {"A", "A", "A"};
        assertEquals(Collections.singletonList(" ('A' <= CODE AND CODE <= 'A') "),
                RdbmsRangeSplitWrap.wrapRange(points, "CODE", "'", DataBaseType.Oracle));
    }
}
