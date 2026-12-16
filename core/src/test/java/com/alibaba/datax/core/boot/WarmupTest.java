package com.alibaba.datax.core.boot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * warmup 的枚举/跳过/汇总。文案是 release.yml 的护栏依赖项，必须与 datax.py 一致。
 */
class WarmupTest {

    private String capture(Path home, String spec, boolean[] result) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        PrintStream originalOut = System.out;
        PrintStream originalErr = System.err;
        try {
            System.setOut(new PrintStream(out, true, "UTF-8"));
            System.setErr(new PrintStream(err, true, "UTF-8"));
            result[0] = Warmup.run(home, spec);
        } finally {
            System.setOut(originalOut);
            System.setErr(originalErr);
        }
        return out.toString("UTF-8") + err.toString("UTF-8");
    }

    @Test
    void emptyHomePrintsNothingToDo(@TempDir Path home) throws Exception {
        boolean[] result = new boolean[1];
        String output = capture(home, "all", result);
        assertTrue(result[0]);
        assertTrue(output.contains("[DataX] 没有需要下载依赖的插件。"), output);
    }

    @Test
    void skipsPluginsWithoutThirdPartyDeps(@TempDir Path home) throws Exception {
        Files.createDirectories(home.resolve("plugin").resolve("reader").resolve("streamreader"));
        Files.createDirectories(home.resolve("plugin").resolve("writer").resolve("streamwriter"));
        boolean[] result = new boolean[1];
        String output = capture(home, "streamreader,streamwriter", result);
        assertTrue(result[0]);
        assertTrue(output.contains("[DataX] 插件 reader/streamreader 无第三方依赖，跳过。"), output);
        assertTrue(output.contains("[DataX] warmup 完成：成功 0，跳过 2，失败 0。"), output);
    }

    @Test
    void unknownPluginWarns(@TempDir Path home) throws Exception {
        boolean[] result = new boolean[1];
        String output = capture(home, "nosuchplugin", result);
        assertTrue(result[0]);
        assertTrue(output.contains("[Warn] 找不到插件：nosuchplugin"), output);
    }

    @Test
    void allEnumeratesOnlyPluginsWithManifest(@TempDir Path home) throws Exception {
        Path withDeps = Files.createDirectories(home.resolve("plugin").resolve("reader").resolve("aaa"));
        Files.write(withDeps.resolve("deps-pom.xml"), "<project/>".getBytes(StandardCharsets.UTF_8));
        Files.createDirectories(home.resolve("plugin").resolve("reader").resolve("bbb"));
        boolean[] result = new boolean[1];
        String output = capture(home, "all", result);
        // 没有 wrapper：aaa 下载失败，bbb 不在目标里（无清单）
        assertFalse(result[0]);
        assertTrue(output.contains("[DataX] warmup 完成：成功 0，跳过 0，失败 1。"), output);
        assertTrue(output.contains("[Error] 以下插件依赖下载失败：reader/aaa"), output);
        assertFalse(output.contains("reader/bbb"), output);
    }

    @Test
    void engineFailureStopsWarmup(@TempDir Path home) throws Exception {
        Path lib = Files.createDirectories(home.resolve("lib"));
        Files.write(lib.resolve("deps-pom.xml"), "<project/>".getBytes(StandardCharsets.UTF_8));
        boolean[] result = new boolean[1];
        String output = capture(home, "all", result);
        assertFalse(result[0]);
        assertTrue(output.contains("轻量版缺少 Maven Wrapper"), output);
        assertEquals(-1, output.indexOf("warmup 完成"), "引擎失败就不该继续汇总");
    }
}