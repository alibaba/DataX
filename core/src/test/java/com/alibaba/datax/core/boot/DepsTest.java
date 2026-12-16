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
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * 依赖补齐：跳过 / 标记命中 / 清单变更重拉 / 失败返回 false。
 * 用假 mvnw（只记次数）验证调用链，不联网。
 */
class DepsTest {

    private Path fakeMvnw(Path home, int exitCode) throws Exception {
        Path wrapper = Files.createDirectories(home.resolve("bin").resolve(".mvn"));
        Path mvnw = wrapper.resolve("mvnw");
        Path counter = home.resolve("mvnw-calls.txt");
        Files.write(mvnw, ("#!/usr/bin/env bash\n"
                + "echo call >> \"" + counter + "\"\n"
                + "exit " + exitCode + "\n").getBytes(StandardCharsets.UTF_8));
        mvnw.toFile().setExecutable(true);
        return counter;
    }

    private int calls(Path counter) throws Exception {
        return Files.exists(counter)
                ? Files.readAllLines(counter, StandardCharsets.UTF_8).size() : 0;
    }

    @Test
    void noManifestMeansSkip(@TempDir Path home) throws Exception {
        Path dir = Files.createDirectories(home.resolve("lib"));
        assertTrue(Deps.ensure(home, dir, "引擎 lib"));
        assertFalse(Files.exists(dir.resolve(".deps-ok")));
    }

    @Test
    void downloadsOnceThenUsesMarker(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "假 mvnw 是 shell 脚本，Windows 跳过");
        Path counter = fakeMvnw(home, 0);
        Path dir = Files.createDirectories(home.resolve("lib"));
        Path pom = dir.resolve("deps-pom.xml");
        Files.write(pom, "<project/>".getBytes(StandardCharsets.UTF_8));

        assertTrue(Deps.ensure(home, dir, "引擎 lib"));
        assertEquals(1, calls(counter));
        String marker = new String(Files.readAllBytes(dir.resolve(".deps-ok")), StandardCharsets.UTF_8).trim();
        assertEquals(Deps.sha256(pom), marker);

        assertTrue(Deps.ensure(home, dir, "引擎 lib"));
        assertEquals(1, calls(counter), "标记命中后不应再下载");
    }

    @Test
    void manifestChangeTriggersRefetch(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "假 mvnw 是 shell 脚本，Windows 跳过");
        Path counter = fakeMvnw(home, 0);
        Path dir = Files.createDirectories(home.resolve("lib"));
        Path pom = dir.resolve("deps-pom.xml");
        Files.write(pom, "<project>1</project>".getBytes(StandardCharsets.UTF_8));
        assertTrue(Deps.ensure(home, dir, "引擎 lib"));
        Files.write(pom, "<project>2</project>".getBytes(StandardCharsets.UTF_8));
        assertTrue(Deps.ensure(home, dir, "引擎 lib"));
        assertEquals(2, calls(counter));
    }

    @Test
    void failedDownloadReturnsFalseAndLeavesNoMarker(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "假 mvnw 是 shell 脚本，Windows 跳过");
        fakeMvnw(home, 3);
        Path dir = Files.createDirectories(home.resolve("lib"));
        Files.write(dir.resolve("deps-pom.xml"), "<project/>".getBytes(StandardCharsets.UTF_8));
        assertFalse(Deps.ensure(home, dir, "引擎 lib"));
        assertFalse(Files.exists(dir.resolve(".deps-ok")));
    }

    @Test
    void missingWrapperIsReported(@TempDir Path home) throws Exception {
        Path dir = Files.createDirectories(home.resolve("lib"));
        Files.write(dir.resolve("deps-pom.xml"), "<project/>".getBytes(StandardCharsets.UTF_8));
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        PrintStream original = System.err;
        try {
            System.setErr(new PrintStream(captured, true, "UTF-8"));
            assertFalse(Deps.ensure(home, dir, "引擎 lib"));
        } finally {
            System.setErr(original);
        }
        assertTrue(captured.toString("UTF-8").contains("轻量版缺少 Maven Wrapper"));
    }
}