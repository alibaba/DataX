package com.alibaba.datax.core.boot;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 参数解析：写法、默认值、报错退出码都要与 datax.py 的 optparse 对齐。 */
class OptionParserTest {

    @Test
    void defaultsMatchPython() throws Exception {
        Options options = OptionParser.parse(new String[]{"job.json"});
        assertEquals("standalone", options.mode);
        assertEquals("-1", options.jobid);
        assertEquals("info", options.loglevel);
        assertNull(options.params);
        assertNull(options.jvmParameters);
        assertFalse(options.remoteDebug);
        assertEquals("job.json", options.job());
    }

    @Test
    void attachedAndSeparatedValues() throws Exception {
        assertEquals("-Dk=v", OptionParser.parse(new String[]{"-p-Dk=v", "j"}).params);
        assertEquals("-Dk=v", OptionParser.parse(new String[]{"-p", "-Dk=v", "j"}).params);
        assertEquals("-Dk=v", OptionParser.parse(new String[]{"--params=-Dk=v", "j"}).params);
        assertEquals("-Dk=v", OptionParser.parse(new String[]{"--params", "-Dk=v", "j"}).params);
        assertEquals("-Xmx2g", OptionParser.parse(new String[]{"-j-Xmx2g", "j"}).jvmParameters);
        assertEquals("-Xmx2g", OptionParser.parse(new String[]{"--jvm=-Xmx2g", "j"}).jvmParameters);
    }

    @Test
    void valueKeepsSpacesAndQuotes() throws Exception {
        String sql = "-Dsql=select * from t where name = 'a b'";
        assertEquals(sql, OptionParser.parse(new String[]{"-p" + sql, "job.json"}).params);
    }

    @Test
    void repeatedParamsAndJvmAccumulate() throws Exception {
        Options options = OptionParser.parse(new String[]{
                "-p-Da=1", "-p-Db=2", "--params=-Dc=3", "-j-Xmx2g", "--jvm=-Xms1g", "j.json"});
        assertEquals("-Da=1 -Db=2 -Dc=3", options.params);
        assertEquals("-Xmx2g -Xms1g", options.jvmParameters);
    }

    @Test
    void combinedShortFlags() throws Exception {
        Options options = OptionParser.parse(new String[]{"-dV", "job.json"});
        assertTrue(options.remoteDebug);
        assertTrue(options.version);
    }

    @Test
    void doubleDashStopsOptionParsing() throws Exception {
        Options options = OptionParser.parse(new String[]{"--", "-weird-name.json"});
        assertEquals("-weird-name.json", options.job());
    }

    @Test
    void negativeNumberIsPositional() throws Exception {
        assertEquals("-1", OptionParser.parse(new String[]{"-1"}).job());
    }

    @Test
    void unknownOptionFailsWithUsageCode() {
        BootException error = assertThrows(BootException.class,
                () -> OptionParser.parse(new String[]{"--bogus"}));
        assertEquals(ExitCode.USAGE, error.exitCode());
        assertTrue(error.getMessage().contains("no such option"));
    }

    @Test
    void longAbbreviationIsRejected() {
        // 刻意不支持缩写：脚本只认全名，接受缩写会让 -j 的堆参数静默丢失
        assertThrows(BootException.class, () -> OptionParser.parse(new String[]{"--vers"}));
    }

    @Test
    void missingValueFails() {
        BootException error = assertThrows(BootException.class,
                () -> OptionParser.parse(new String[]{"-p"}));
        assertEquals(ExitCode.USAGE, error.exitCode());
    }

    @Test
    void flagWithValueFails() {
        assertThrows(BootException.class, () -> OptionParser.parse(new String[]{"--debug=1"}));
    }

    @Test
    void multiplePositionalsAreKeptForMainToReject() throws Exception {
        Options options = OptionParser.parse(new String[]{"a.json", "b.json"});
        assertEquals(2, options.positional.size());
        assertNull(options.job());
    }

    @Test
    void helpListsEveryPythonOption() {
        String help = OptionParser.help();
        for (String name : new String[]{"--jvm", "--jobid", "--mode", "--params", "--reader",
                "--writer", "--warmup", "--debug", "--loglevel", "--version", "--help"}) {
            assertTrue(help.contains(name), "help 缺少选项 " + name);
        }
    }
}