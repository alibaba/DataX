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
        System.clearProperty("dataxTestStrUtil.db");
        System.clearProperty("dataxTestStrUtil.db.name");
        System.clearProperty("dataxTestStrUtil.a_b.c_9");
        System.clearProperty("dataxTestStrUtil.blank");
        System.clearProperty("dataxTestStrUtil.literal");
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
    @DisplayName("带点号的变量名在 ${x} 与 $x 两种写法下都能整体替换")
    public void testReplaceVariableDottedName() {
        System.setProperty("dataxTestStrUtil.db.name", "orders");
        assertEquals("orders", StrUtil.replaceVariable("${dataxTestStrUtil.db.name}"));
        assertEquals("orders", StrUtil.replaceVariable("$dataxTestStrUtil.db.name"));
        assertEquals("jdbc:mysql://h:3306/orders",
                StrUtil.replaceVariable("jdbc:mysql://h:3306/${dataxTestStrUtil.db.name}"));
        // 同一段文本里多次出现同一占位符
        assertEquals("orders/orders",
                StrUtil.replaceVariable("${dataxTestStrUtil.db.name}/$dataxTestStrUtil.db.name"));
    }

    @Test
    @DisplayName("点号、下划线、数字混合的变量名可替换")
    public void testReplaceVariableUnderscoreAndDigits() {
        System.setProperty("dataxTestStrUtil.a_b.c_9", "mixed");
        assertEquals("mixed", StrUtil.replaceVariable("${dataxTestStrUtil.a_b.c_9}"));
        assertEquals("mixed", StrUtil.replaceVariable("$dataxTestStrUtil.a_b.c_9"));
    }

    @Test
    @DisplayName("带点变量未定义时两种写法都保持原样，即使短名前缀属性存在")
    public void testReplaceVariableDottedNameUndefined() {
        String braced = "${dataxTestStrUtil.db.name}";
        String bare = "$dataxTestStrUtil.db.name";
        assertEquals(braced, StrUtil.replaceVariable(braced));
        assertEquals(bare, StrUtil.replaceVariable(bare));

        // 只定义了短名属性时，不能截断带点占位符去查短名，必须整体保持原样
        System.setProperty("dataxTestStrUtil.db", "SHORT");
        assertEquals(braced, StrUtil.replaceVariable(braced));
        assertEquals(bare, StrUtil.replaceVariable(bare));
        assertEquals("SHORT-" + braced,
                StrUtil.replaceVariable("${dataxTestStrUtil.db}-" + braced));
    }

    @Test
    @DisplayName("短占位符与以其为前缀的长占位符共存时各自独立替换")
    public void testReplaceVariablePrefixCollision() {
        System.setProperty("dataxTestStrUtil.db", "SHORT");
        System.setProperty("dataxTestStrUtil.db.name", "orders");
        assertEquals("SHORT and orders",
                StrUtil.replaceVariable("$dataxTestStrUtil.db and $dataxTestStrUtil.db.name"));
        assertEquals("orders and SHORT",
                StrUtil.replaceVariable("${dataxTestStrUtil.db.name} and ${dataxTestStrUtil.db}"));
    }

    @Test
    @DisplayName("裸写法后紧跟句点时，句点不被并入变量名")
    public void testReplaceVariableBareNameFollowedByDot() {
        System.setProperty("dataxTestStrUtil.db", "SHORT");
        assertEquals("cost SHORT.", StrUtil.replaceVariable("cost $dataxTestStrUtil.db."));
        // 双点号不是合法分隔，只替换第一段
        assertEquals("SHORT..name", StrUtil.replaceVariable("$dataxTestStrUtil.db..name"));
    }

    @Test
    @DisplayName("属性值中的 $ 与 \\ 按字面输出，不被再次解释")
    public void testReplaceVariableValueIsLiteral() {
        System.setProperty("dataxTestStrUtil.literal", "$dataxTestStrUtil.db\\path");
        System.setProperty("dataxTestStrUtil.db", "SHORT");
        assertEquals("$dataxTestStrUtil.db\\path",
                StrUtil.replaceVariable("${dataxTestStrUtil.literal}"));
    }

    @Test
    @DisplayName("属性值为空白时视同未定义，占位符保持原样")
    public void testReplaceVariableBlankValueKeepsPlaceholder() {
        System.setProperty("dataxTestStrUtil.blank", "   ");
        assertEquals("${dataxTestStrUtil.blank}",
                StrUtil.replaceVariable("${dataxTestStrUtil.blank}"));
        System.setProperty("dataxTestStrUtil.blank", "");
        assertEquals("$dataxTestStrUtil.blank",
                StrUtil.replaceVariable("$dataxTestStrUtil.blank"));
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