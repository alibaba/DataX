package com.alibaba.datax.common.util;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * StrUtil 负责日志/统计可读性格式化、配置变量替换以及敏感信息脱敏，是 common 里被广泛复用的小工具。
 */
public class StrUtilTest {

    @AfterEach
    public void tearDown() {
        System.clearProperty("dataxTestStrUtil");
    }

    @Test
    @DisplayName("字节数按 B/KB/MB/GB/TB 逐级格式化，保留两位小数")
    public void testStringify() {
        assertEquals("0B", StrUtil.stringify(0));
        assertEquals("1023B", StrUtil.stringify(1023));
        assertEquals("1.00KB", StrUtil.stringify(1024));
        assertEquals("1.50KB", StrUtil.stringify(1536));
        assertEquals("1.00MB", StrUtil.stringify(1024L * 1024L));
        assertEquals("1.00GB", StrUtil.stringify(1024L * 1024L * 1024L));
        assertEquals("1.00TB", StrUtil.stringify(1024L * 1024L * 1024L * 1024L));
    }

    @Test
    @DisplayName("变量替换命中系统属性时取属性值，否则保持占位符原文")
    public void testReplaceVariable() {
        System.setProperty("dataxTestStrUtil", "replaced");
        assertEquals("replaced", StrUtil.replaceVariable("${dataxTestStrUtil}"));
        assertEquals("prefix-replaced-suffix",
                StrUtil.replaceVariable("prefix-${dataxTestStrUtil}-suffix"));
        assertEquals("replaced", StrUtil.replaceVariable("$dataxTestStrUtil"));

        String unknown = "${dataxTestStrUtilUndefined}";
        assertEquals(unknown, StrUtil.replaceVariable(unknown));
    }

    @Test
    @DisplayName("compressMiddle 只保留头尾并在超长时插入省略号")
    public void testCompressMiddle() {
        assertEquals("abc...xyz", StrUtil.compressMiddle("abcdefghijklmnopqrstuvwxyz", 3, 3));
        assertEquals("short", StrUtil.compressMiddle("short", 3, 3));
        assertEquals("exact", StrUtil.compressMiddle("exact", 2, 3));
        assertThrows(NullPointerException.class, () -> StrUtil.compressMiddle(null, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> StrUtil.compressMiddle("value", 0, 1));
        assertThrows(IllegalArgumentException.class, () -> StrUtil.compressMiddle("value", 1, 0));
    }

    @Test
    @DisplayName("MD5 输出 32 位小写十六进制，且与已知值一致")
    public void testGetMd5() {
        assertEquals("5d41402abc4b2a76b9719d911017c592", StrUtil.getMd5("hello"));
        assertEquals("d41d8cd98f00b204e9800998ecf8427e", StrUtil.getMd5(""));
        assertEquals(32, StrUtil.getMd5("datax").length());
    }

    @Test
    @DisplayName("字符串为空时不参与压缩")
    public void testCompressMiddleEmptyString() {
        assertEquals("", StrUtil.compressMiddle("", 1, 1));
    }
}