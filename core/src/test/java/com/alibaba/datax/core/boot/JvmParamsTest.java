package com.alibaba.datax.core.boot;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** -p 切分（issue #1851）与日志名清洗（Windows 反斜杠回归）。 */
class JvmParamsTest {

    @Test
    void splitsOnJvmParameterBoundaries() {
        assertEquals(Arrays.asList("-Da=1", "-Db=2"),
                JvmParams.split("-Da=1 -Db=2"));
    }

    @Test
    void keepsSpacesAndSingleQuotesInsideValue() {
        List<String> split = JvmParams.split("-Dsql=select * from t where name = 'a b' -Dx=1");
        assertEquals(2, split.size());
        assertEquals("-Dsql=select * from t where name = 'a b'", split.get(0));
        assertEquals("-Dx=1", split.get(1));
    }

    @Test
    void negativeNumberDoesNotStartNewParameter() {
        assertEquals(Collections.singletonList("-Doffset=-1"), JvmParams.split("-Doffset=-1"));
    }

    @Test
    void leadingTextBeforeFirstParameterIsKept() {
        assertEquals(Arrays.asList("junk", "-Da=1"), JvmParams.split("junk -Da=1"));
    }

    @Test
    void emptyAndNullAreEmpty() {
        assertTrue(JvmParams.split(null).isEmpty());
        assertTrue(JvmParams.split("   ").isEmpty());
    }

    @Test
    void logFileNameReplacesBackslashSlashAndDot() {
        String name = JvmParams.logFileName("C:\\datax\\job\\sample.json");
        assertFalse(name.contains("\\"), "日志名残留反斜杠: " + name);
        assertFalse(name.contains("/"));
        assertFalse(name.contains("."));
    }

    @Test
    void logFileNameUsesLastTwentyCharacters() {
        String longPath = "/very/long/path/abcdefghijklmnopqrstuvwxyz.json";
        String name = JvmParams.logFileName(longPath);
        assertEquals(20, name.length());
        assertEquals(longPath.substring(longPath.length() - 20)
                .replace('/', '_').replace('.', '_'), name);
    }
}