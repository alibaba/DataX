package com.alibaba.datax.common.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * RangeSplitUtil 负责读者插件的并发切分（数值区间、ASCII 字符串区间、List 切分），
 * 这里覆盖切分边界与非法入参。
 */
public class RangeSplitUtilTest {

    @Test
    @DisplayName("long 区间切分为连续的 N+1 个端点")
    public void testDoLongSplit() {
        long[] split = RangeSplitUtil.doLongSplit(0L, 100L, 4);
        assertEquals(5, split.length);
        assertEquals(0L, split[0]);
        assertEquals(100L, split[split.length - 1]);
        // 端点必须严格递增，且不重不漏
        for (int i = 1; i < split.length; i++) {
            assertTrue(split[i] > split[i - 1], "split points must be increasing");
        }
    }

    @Test
    @DisplayName("左右区间相同时只返回两个相同端点")
    public void testDoLongSplitWithSameBoundary() {
        long[] split = RangeSplitUtil.doLongSplit(7L, 7L, 3);
        assertEquals(2, split.length);
        assertEquals(7L, split[0]);
        assertEquals(7L, split[1]);
    }

    @Test
    @DisplayName("区间远小于切分份数时退化为按剩余粒度切分")
    public void testDoLongSplitWithMoreSlicesThanValues() {
        long[] split = RangeSplitUtil.doLongSplit(0L, 3L, 10);
        assertEquals(4, split.length);
        assertEquals(0L, split[0]);
        assertEquals(3L, split[split.length - 1]);
    }

    @Test
    @DisplayName("切分份数必须 >= 1，null 区间报错")
    public void testDoBigIntegerSplitValidation() {
        assertThrows(IllegalArgumentException.class,
                () -> RangeSplitUtil.doBigIntegerSplit(java.math.BigInteger.ONE,
                        java.math.BigInteger.TEN, 0));
        assertThrows(IllegalArgumentException.class,
                () -> RangeSplitUtil.doBigIntegerSplit(null, java.math.BigInteger.TEN, 2));
        assertThrows(IllegalArgumentException.class,
                () -> RangeSplitUtil.doBigIntegerSplit(java.math.BigInteger.ONE, null, 2));
    }

    @Test
    @DisplayName("左右端点顺序颠倒时自动纠正")
    public void testDoBigIntegerSplitReversesRange() {
        java.math.BigInteger[] split = RangeSplitUtil.doBigIntegerSplit(
                java.math.BigInteger.valueOf(10), java.math.BigInteger.valueOf(2), 4);
        assertEquals(java.math.BigInteger.valueOf(2), split[0]);
        assertEquals(java.math.BigInteger.valueOf(10), split[split.length - 1]);
    }

    @Test
    @DisplayName("ASCII 字符串切分保留首尾原始字符串")
    public void testDoAsciiStringSplit() {
        String[] split = RangeSplitUtil.doAsciiStringSplit("aa", "zz", 3);
        assertEquals("aa", split[0]);
        assertEquals("zz", split[split.length - 1]);
        for (int i = 1; i < split.length - 1; i++) {
            assertTrue(split[i].compareTo(split[i - 1]) > 0);
            assertTrue(split[i].compareTo("zz") < 0);
        }
    }

    @Test
    @DisplayName("非 ASCII 字符串不参与切分，直接报错")
    public void testAsciiStringSplitRejectsNonAscii() {
        assertThrows(IllegalArgumentException.class,
                () -> RangeSplitUtil.stringToBigInteger("中文", 128));
    }

    @Test
    @DisplayName("字符串->整数->字符串可逆")
    public void testStringToBigIntegerRoundTrip() {
        String value = "2019-01-02 10:00:00";
        java.math.BigInteger number = RangeSplitUtil.stringToBigInteger(value, 128);
        String[] split = RangeSplitUtil.doAsciiStringSplit(value, value, 2);
        assertEquals(value, split[0]);
        assertEquals(value, split[1]);
        assertTrue(number.signum() > 0);
    }

    @Test
    @DisplayName("getMinAndMaxCharacter 返回字符串中最小/最大字符")
    public void testGetMinAndMaxCharacter() {
        org.apache.commons.lang3.tuple.Pair<Character, Character> pair =
                RangeSplitUtil.getMinAndMaxCharacter("hello");
        assertEquals(Character.valueOf('e'), pair.getLeft());
        assertEquals(Character.valueOf('o'), pair.getRight());
        assertThrows(IllegalArgumentException.class,
                () -> RangeSplitUtil.getMinAndMaxCharacter("中文"));
    }

    @Test
    @DisplayName("List 切分的结果不重不漏")
    public void testDoListSplit() {
        List<Integer> source = Arrays.asList(0, 1, 2, 3, 4, 5, 6);
        List<List<Integer>> split = RangeSplitUtil.doListSplit(source, 3);
        assertEquals(3, split.size());

        List<Integer> merged = new ArrayList<Integer>();
        for (List<Integer> part : split) {
            assertFalse(part.isEmpty());
            merged.addAll(part);
        }
        assertEquals(source, merged);
    }

    @Test
    @DisplayName("List 为空或 null 时返回空列表")
    public void testDoListSplitEmpty() {
        assertTrue(RangeSplitUtil.doListSplit(null, 3).isEmpty());
        assertTrue(RangeSplitUtil.doListSplit(Collections.<Integer>emptyList(), 3).isEmpty());
    }

    @Test
    @DisplayName("List 元素少于切分份数时每个元素单独成片")
    public void testDoListSplitWithFewerElements() {
        List<List<String>> result = RangeSplitUtil.doListSplit(Arrays.asList("a", "b"), 10);
        assertEquals(2, result.size());
        assertEquals(Arrays.asList("a"), result.get(0));
        assertEquals(Arrays.asList("b"), result.get(1));
    }

    // ---------- doTimestampSplit：时间区间切分（#201） ----------

    private static Timestamp ts(String value) {
        return Timestamp.valueOf(value);
    }

    @Test
    @DisplayName("timestamp 多切分点：按毫秒均分，端点连续且末段上界为真实 max")
    public void testDoTimestampSplitMultiplePoints() {
        String[] split = RangeSplitUtil.doTimestampSplit(
                ts("2024-01-01 00:00:00"), ts("2024-01-01 00:00:10"), 5);
        assertEquals(6, split.length);
        assertEquals("2024-01-01 00:00:00", split[0]);
        assertEquals("2024-01-01 00:00:02", split[1]);
        assertEquals("2024-01-01 00:00:04", split[2]);
        assertEquals("2024-01-01 00:00:06", split[3]);
        assertEquals("2024-01-01 00:00:08", split[4]);
        assertEquals("2024-01-01 00:00:10", split[5]);
        // 端点严格递增，保证不重不漏
        for (int i = 1; i < split.length; i++) {
            assertTrue(split[i].compareTo(split[i - 1]) > 0);
        }
    }

    @Test
    @DisplayName("timestamp 亚秒精度 max：末段上界保留真实值，不被秒级截断丢数据")
    public void testDoTimestampSplitKeepsSubSecondMax() {
        String[] split = RangeSplitUtil.doTimestampSplit(
                ts("2024-01-01 00:00:00"), ts("2024-01-01 00:00:10.500"), 5);
        assertEquals(6, split.length);
        assertEquals("2024-01-01 00:00:08", split[4]);
        // 末段上界必须是真实的 10.5，而不是截断后的 10
        assertEquals("2024-01-01 00:00:10.5", split[5]);
    }

    @Test
    @DisplayName("date 列（午夜值）多切分点：输出 yyyy-MM-dd HH:mm:ss")
    public void testDoTimestampSplitDateValues() {
        String[] split = RangeSplitUtil.doTimestampSplit(
                ts("2024-01-01 00:00:00"), ts("2024-01-11 00:00:00"), 5);
        assertEquals(6, split.length);
        assertEquals("2024-01-01 00:00:00", split[0]);
        assertEquals("2024-01-03 00:00:00", split[1]);
        assertEquals("2024-01-11 00:00:00", split[5]);
    }

    @Test
    @DisplayName("单切分点（份数=1）：返回首尾两个端点")
    public void testDoTimestampSplitSingleSlice() {
        String[] split = RangeSplitUtil.doTimestampSplit(
                ts("2024-01-01 00:00:00"), ts("2024-01-02 00:00:00"), 1);
        assertEquals(2, split.length);
        assertEquals("2024-01-01 00:00:00", split[0]);
        assertEquals("2024-01-02 00:00:00", split[1]);
    }

    @Test
    @DisplayName("min==max：退化为两个相同端点（单个闭区间）")
    public void testDoTimestampSplitSameBoundary() {
        String[] split = RangeSplitUtil.doTimestampSplit(
                ts("2024-01-01 00:00:00"), ts("2024-01-01 00:00:00"), 3);
        assertEquals(2, split.length);
        assertEquals("2024-01-01 00:00:00", split[0]);
        assertEquals("2024-01-01 00:00:00", split[1]);
    }

    @Test
    @DisplayName("亚秒区间 + 大份数：秒级截断后去重，仍保留首尾不产生空分片")
    public void testDoTimestampSplitSubSecondRangeCollapses() {
        String[] split = RangeSplitUtil.doTimestampSplit(
                ts("2024-01-01 00:00:00"), ts("2024-01-01 00:00:00.900"), 10);
        assertEquals(2, split.length);
        assertEquals("2024-01-01 00:00:00", split[0]);
        assertEquals("2024-01-01 00:00:00.9", split[1]);
    }

    @Test
    @DisplayName("左右端点顺序颠倒时自动纠正")
    public void testDoTimestampSplitReversesRange() {
        String[] split = RangeSplitUtil.doTimestampSplit(
                ts("2024-01-11 00:00:00"), ts("2024-01-01 00:00:00"), 5);
        assertEquals("2024-01-01 00:00:00", split[0]);
        assertEquals("2024-01-11 00:00:00", split[split.length - 1]);
    }

    @Test
    @DisplayName("null 区间或份数 < 1 报错")
    public void testDoTimestampSplitValidation() {
        assertThrows(IllegalArgumentException.class,
                () -> RangeSplitUtil.doTimestampSplit(null, ts("2024-01-01 00:00:00"), 2));
        assertThrows(IllegalArgumentException.class,
                () -> RangeSplitUtil.doTimestampSplit(ts("2024-01-01 00:00:00"), null, 2));
        assertThrows(IllegalArgumentException.class,
                () -> RangeSplitUtil.doTimestampSplit(
                        ts("2024-01-01 00:00:00"), ts("2024-01-02 00:00:00"), 0));
    }
}