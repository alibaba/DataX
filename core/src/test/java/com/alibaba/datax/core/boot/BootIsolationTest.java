package com.alibaba.datax.core.boot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * 关键护栏：classpath 上<b>只有 core 的编译产物</b>（没有任何三方 jar）时，
 * 引导层的离线路径必须全部可用。任何一处三方泄漏都会在这里变成
 * NoClassDefFoundError —— 轻量包首次运行就是这个场景。
 */
class BootIsolationTest {

    private void assertNoLeakage(BootHomes.Result result) {
        assertFalse(result.output.contains("NoClassDefFoundError"), result.output);
        assertFalse(result.output.contains("ClassNotFoundException"), result.output);
    }

    @Test
    void versionWorksWithoutThirdPartyJars(@TempDir Path home) throws Exception {
        BootHomes.Result result = BootHomes.runJava(home, BootHomes.coreClasses().toString(),
                home.toString(), "--version");
        assertEquals(0, result.exitCode, result.output);
        assertNoLeakage(result);
        assertTrue(result.output.trim().startsWith("DATAX-OPENSOURCE-"), result.output);
        assertEquals(1, result.output.trim().split("\\R").length, "--version 只应输出一行");
    }

    @Test
    void helpWorksWithoutThirdPartyJars(@TempDir Path home) throws Exception {
        BootHomes.Result result = BootHomes.runJava(home, BootHomes.coreClasses().toString(),
                home.toString(), "--help");
        assertEquals(0, result.exitCode, result.output);
        assertNoLeakage(result);
        assertTrue(result.output.contains("--warmup"), result.output);
    }

    @Test
    void templateWorksWithoutThirdPartyJars(@TempDir Path home) throws Exception {
        BootHomes.installTemplate(home, "reader", "streamreader");
        BootHomes.installTemplate(home, "writer", "streamwriter");
        BootHomes.Result result = BootHomes.runJava(home, BootHomes.coreClasses().toString(),
                home.toString(), "-r", "streamreader", "-w", "streamwriter");
        assertEquals(0, result.exitCode, result.output);
        assertNoLeakage(result);
        assertTrue(result.output.contains("\"reader\""), result.output);
        assertTrue(result.output.contains("\"streamreader\""), result.output);
    }

    @Test
    void warmupWorksWithoutThirdPartyJars(@TempDir Path home) throws Exception {
        Files.createDirectories(home.resolve("plugin").resolve("reader").resolve("streamreader"));
        BootHomes.Result result = BootHomes.runJava(home, BootHomes.coreClasses().toString(),
                home.toString(), "--warmup", "all");
        assertEquals(0, result.exitCode, result.output);
        assertNoLeakage(result);
        assertTrue(result.output.contains("没有需要下载依赖的插件"), result.output);
    }

    @Test
    void missingJobFailsWithHelp(@TempDir Path home) throws Exception {
        BootHomes.Result result = BootHomes.runJava(home, BootHomes.coreClasses().toString(),
                home.toString());
        assertEquals(ExitCode.FAIL, result.exitCode, result.output);
        assertTrue(result.output.contains("Usage:"), result.output);
    }

    @Test
    void versionMatchesPythonLauncher(@TempDir Path home) throws Exception {
        String python = BootHomes.pythonCommand();
        assumeTrue(python != null, "本机没有 python，跳过与 datax.py 的版本对拍");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        BootHomes.Result boot = BootHomes.runJava(home, BootHomes.coreClasses().toString(),
                home.toString(), "--version");
        BootHomes.Result py = BootHomes.run(home, java.util.Arrays.asList(
                python, home.resolve("bin").resolve("datax.py").toString(), "--version"), 120);
        assertEquals(0, py.exitCode, py.output);
        assertEquals(py.output.trim(), boot.output.trim());
    }
}