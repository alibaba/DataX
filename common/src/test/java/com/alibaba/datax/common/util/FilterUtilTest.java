package com.alibaba.datax.common.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FilterUtil 用于 hdfsreader/txtfilereader/odpsreader 的通配符路径与分区筛选。
 */
public class FilterUtilTest {

    @Test
    @DisplayName("通配符 * 等价于正则 .*")
    public void testFilterByRegularWithWildcard() {
        List<String> all = Arrays.asList("pt=20240101", "pt=20240102", "dt=20240101");
        assertEquals(Arrays.asList("pt=20240101", "pt=20240102"),
                FilterUtil.filterByRegular(all, "pt=*"));
    }

    @Test
    @DisplayName("正则表达式按全文匹配（matches），不是包含匹配")
    public void testFilterByRegularIsFullMatch() {
        List<String> all = Arrays.asList("abc", "xabc", "abcd");
        assertEquals(Collections.singletonList("abc"), FilterUtil.filterByRegular(all, "abc"));
        assertEquals(Arrays.asList("abc", "xabc"), FilterUtil.filterByRegular(all, ".*abc"));
    }

    @Test
    @DisplayName("结果按原顺序去重")
    public void testFilterByRegularDeduplicate() {
        List<String> all = Arrays.asList("a1", "a1", "a2");
        assertEquals(Arrays.asList("a1", "a2"), FilterUtil.filterByRegular(all, "a*"));
    }

    @Test
    @DisplayName("多个正则的结果合并去重")
    public void testFilterByRegulars() {
        List<String> all = Arrays.asList("pt=20240101", "pt=20240102", "dt=20240101", "dt=20240102");
        List<String> result = FilterUtil.filterByRegulars(all,
                Arrays.asList("pt=20240101", "dt=*"));
        assertEquals(Arrays.asList("pt=20240101", "dt=20240101", "dt=20240102"), result);
    }

    @Test
    @DisplayName("无匹配项返回空列表")
    public void testFilterNoMatch() {
        assertTrue(FilterUtil.filterByRegular(Arrays.asList("a", "b"), "c*").isEmpty());
        assertTrue(FilterUtil.filterByRegulars(Arrays.asList("a"), Collections.singletonList("b")).isEmpty());
    }
}