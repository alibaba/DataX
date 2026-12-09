package com.alibaba.datax.plugin.rdbms.util;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * 覆盖 #1071：DataX 追加 jdbcUrl 属性时，用户已经写过的同名属性必须让位，
 * 否则驱动「重复属性取最后一个」会让用户的配置永远失效。
 *
 * 同时锁住未配置场景下的输出，保证存量作业拼出来的 URL 逐字不变。
 */
public class DataBaseTypeJdbcSuffixTest {

    private static final String PLAIN = "jdbc:mysql://127.0.0.1:3306/db";
    private static final String READER_SUFFIX =
            "yearIsDateType=false&zeroDateTimeBehavior=convertToNull&tinyInt1isBit=false&rewriteBatchedStatements=true";
    private static final String WRITER_SUFFIX =
            "yearIsDateType=false&zeroDateTimeBehavior=convertToNull&rewriteBatchedStatements=true&tinyInt1isBit=false";

    // ── 回归：用户没配任何同名属性时，输出与旧实现逐字一致 ──────────────

    @Test
    public void readerWithoutQueryKeepsLegacyOutput() {
        assertEquals(PLAIN + "?" + READER_SUFFIX, DataBaseType.MySql.appendJDBCSuffixForReader(PLAIN));
    }

    @Test
    public void writerWithoutQueryKeepsLegacyOutput() {
        assertEquals(PLAIN + "?" + WRITER_SUFFIX, DataBaseType.MySql.appendJDBCSuffixForWriter(PLAIN));
    }

    @Test
    public void unrelatedQueryStillGetsFullSuffix() {
        String url = PLAIN + "?useSSL=false&characterEncoding=utf8";
        assertEquals(url + "&" + READER_SUFFIX, DataBaseType.MySql.appendJDBCSuffixForReader(url));
        assertEquals(url + "&" + WRITER_SUFFIX, DataBaseType.MySql.appendJDBCSuffixForWriter(url));
    }

    @Test
    public void otherDataBaseTypesAreUntouched() {
        String url = PLAIN + "?zeroDateTimeBehavior=CONVERT_TO_NULL";
        assertEquals(url, DataBaseType.Oracle.appendJDBCSuffixForReader(url));
        assertEquals(url, DataBaseType.RDBMS.appendJDBCSuffixForReader(url));
        assertEquals(url, DataBaseType.PostgreSQL.appendJDBCSuffixForWriter(url));
    }

    // ── 同名属性让位 ────────────────────────────────────────────────

    @Test
    public void userValueWinsForReader() {
        String url = PLAIN + "?zeroDateTimeBehavior=CONVERT_TO_NULL";
        String actual = DataBaseType.MySql.appendJDBCSuffixForReader(url);
        assertEquals(url + "&yearIsDateType=false&tinyInt1isBit=false&rewriteBatchedStatements=true", actual);
        assertFalse(actual.contains("convertToNull"));
    }

    @Test
    public void userValueWinsForWriter() {
        String url = PLAIN + "?zeroDateTimeBehavior=CONVERT_TO_NULL";
        String actual = DataBaseType.MySql.appendJDBCSuffixForWriter(url);
        assertEquals(url + "&yearIsDateType=false&rewriteBatchedStatements=true&tinyInt1isBit=false", actual);
        assertFalse(actual.contains("convertToNull"));
    }

    @Test
    public void sameNameSameValueIsNotDuplicated() {
        String url = PLAIN + "?zeroDateTimeBehavior=convertToNull";
        String actual = DataBaseType.MySql.appendJDBCSuffixForReader(url);
        assertEquals(url + "&yearIsDateType=false&tinyInt1isBit=false&rewriteBatchedStatements=true", actual);
        assertEquals(1, countOccurrences(actual, "zeroDateTimeBehavior="));
    }

    @Test
    public void nameMatchIsCaseInsensitive() {
        for (String name : new String[] { "ZeroDateTimeBehavior", "ZERODATETIMEBEHAVIOR", "zerodatetimebehavior" }) {
            String url = PLAIN + "?" + name + "=CONVERT_TO_NULL";
            String actual = DataBaseType.MySql.appendJDBCSuffixForReader(url);
            assertFalse("name=" + name, actual.contains("zeroDateTimeBehavior=convertToNull"));
            assertEquals(1, countOccurrences(actual.toLowerCase(), "zerodatetimebehavior="));
        }
    }

    @Test
    public void configuredNameInTheMiddleOfQueryIsHonoured() {
        String url = PLAIN + "?useSSL=false&zeroDateTimeBehavior=CONVERT_TO_NULL&characterEncoding=utf8";
        String actual = DataBaseType.MySql.appendJDBCSuffixForReader(url);
        assertEquals(url + "&yearIsDateType=false&tinyInt1isBit=false&rewriteBatchedStatements=true", actual);
    }

    @Test
    public void everyInjectedPropertyCanBeOverridden() {
        String url = PLAIN + "?yearIsDateType=true";
        assertFalse(DataBaseType.MySql.appendJDBCSuffixForReader(url).contains("yearIsDateType=false"));

        url = PLAIN + "?tinyInt1isBit=true";
        assertFalse(DataBaseType.MySql.appendJDBCSuffixForReader(url).contains("tinyInt1isBit=false"));

        url = PLAIN + "?rewriteBatchedStatements=false";
        assertFalse(DataBaseType.MySql.appendJDBCSuffixForReader(url).contains("rewriteBatchedStatements=true"));

        url = PLAIN + "?rewriteBatchedStatements=false";
        assertFalse(DataBaseType.MySql.appendJDBCSuffixForWriter(url).contains("rewriteBatchedStatements=true"));
    }

    @Test
    public void fullyConfiguredUrlIsReturnedAsIs() {
        String url = PLAIN + "?yearIsDateType=true&zeroDateTimeBehavior=CONVERT_TO_NULL"
                + "&tinyInt1isBit=true&rewriteBatchedStatements=false";
        assertEquals(url, DataBaseType.MySql.appendJDBCSuffixForReader(url));
        assertEquals(url, DataBaseType.MySql.appendJDBCSuffixForWriter(url));
    }

    // ── 边界：空值、裸键、相似键名 ────────────────────────────────────

    @Test
    public void emptyValueCountsAsConfigured() {
        String url = PLAIN + "?zeroDateTimeBehavior=";
        String actual = DataBaseType.MySql.appendJDBCSuffixForReader(url);
        assertEquals(url + "&yearIsDateType=false&tinyInt1isBit=false&rewriteBatchedStatements=true", actual);
    }

    @Test
    public void bareNameWithoutEqualsCountsAsConfigured() {
        String url = PLAIN + "?zeroDateTimeBehavior";
        String actual = DataBaseType.MySql.appendJDBCSuffixForReader(url);
        assertEquals(url + "&yearIsDateType=false&tinyInt1isBit=false&rewriteBatchedStatements=true", actual);
    }

    @Test
    public void similarNamesAreNotTreatedAsConfigured() {
        String url = PLAIN + "?myZeroDateTimeBehavior=CONVERT_TO_NULL&zeroDateTimeBehaviorX=1";
        String actual = DataBaseType.MySql.appendJDBCSuffixForReader(url);
        assertTrue(actual.contains("zeroDateTimeBehavior=convertToNull"));
    }

    @Test
    public void trailingQuestionMarkKeepsLegacyJoin() {
        String url = PLAIN + "?";
        assertEquals(url + "&" + READER_SUFFIX, DataBaseType.MySql.appendJDBCSuffixForReader(url));
    }

    // ── 其余四个注入点 ──────────────────────────────────────────────

    @Test
    public void drdsReaderHonoursUserValue() {
        String url = PLAIN + "?zeroDateTimeBehavior=CONVERT_TO_NULL";
        assertEquals(url + "&yearIsDateType=false&tinyInt1isBit=false&rewriteBatchedStatements=true",
                DataBaseType.DRDS.appendJDBCSuffixForReader(url));
    }

    @Test
    public void oceanBaseReaderHonoursUserValue() {
        String url = PLAIN + "?zeroDateTimeBehavior=CONVERT_TO_NULL";
        assertEquals(url + "&yearIsDateType=false&tinyInt1isBit=false&rewriteBatchedStatements=true",
                DataBaseType.OceanBase.appendJDBCSuffixForReader(url));
    }

    @Test
    public void adbWriterHonoursUserValue() {
        String url = PLAIN + "?zeroDateTimeBehavior=CONVERT_TO_NULL";
        assertEquals(url + "&yearIsDateType=false&rewriteBatchedStatements=true&tinyInt1isBit=false",
                DataBaseType.ADB.appendJDBCSuffixForWriter(url));
    }

    @Test
    public void drdsWriterHonoursUserValue() {
        String url = PLAIN + "?zeroDateTimeBehavior=CONVERT_TO_NULL";
        assertEquals(url + "&yearIsDateType=false", DataBaseType.DRDS.appendJDBCSuffixForWriter(url));
    }

    @Test
    public void oceanBaseWriterHonoursUserValue() {
        String url = PLAIN + "?zeroDateTimeBehavior=CONVERT_TO_NULL";
        assertEquals(url + "&yearIsDateType=false&tinyInt1isBit=false&rewriteBatchedStatements=true",
                DataBaseType.OceanBase.appendJDBCSuffixForWriter(url));
    }

    @Test
    public void yashanDbJdbcUrlIsUntouched() {
        String url = "jdbc:yasdb://127.0.0.1:1688/ym?useSSL=false";
        assertEquals(url, DataBaseType.YashanDB.appendJDBCSuffixForReader(url));
        assertEquals(url, DataBaseType.YashanDB.appendJDBCSuffixForWriter(url));
    }

    private static int countOccurrences(String text, String token) {
        int count = 0;
        int idx = text.indexOf(token);
        while (idx >= 0) {
            count++;
            idx = text.indexOf(token, idx + token.length());
        }
        return count;
    }
}