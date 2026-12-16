package com.alibaba.datax.core.boot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** prepare 步：只在需要引擎时才下载；正式 JVM 发现引擎未就绪要明确报错。 */
class PrepareEngineTest {

    private Path homeWithEngineManifest(Path home) throws Exception {
        Path lib = Files.createDirectories(home.resolve("lib"));
        Files.write(lib.resolve("deps-pom.xml"), "<project/>".getBytes(StandardCharsets.UTF_8));
        BootHomes.fakeMvnw(home, 0);
        Files.write(home.resolve("job.json"), "{}".getBytes(StandardCharsets.UTF_8));
        return home;
    }

    private int calls(Path home) throws Exception {
        return BootHomes.mvnwCalls(home.resolve("mvnw-calls.txt"));
    }

    private BootHomes.Result prepare(Path home, String... args) throws Exception {
        String[] full = new String[args.length + 1];
        full[0] = "--prepare-engine";
        System.arraycopy(args, 0, full, 1, args.length);
        return BootHomes.runJava(home, BootHomes.coreClasses().toString(), home.toString(), full);
    }

    @Test
    void jobTriggersEngineDownload(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "假 mvnw 是 shell 脚本");
        homeWithEngineManifest(home);
        BootHomes.Result result = prepare(home, home.resolve("job.json").toString());
        assertEquals(0, result.exitCode, result.output);
        assertEquals(1, calls(home));
        assertTrue(result.output.contains("引擎依赖下载中"), result.output);
        assertTrue(result.output.contains("引擎依赖就绪"), result.output);
        assertFalse(result.output.contains("From Alibaba"), "prepare 不该打横幅");
    }

    @Test
    void offlinePathsDoNotDownload(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "假 mvnw 是 shell 脚本");
        homeWithEngineManifest(home);
        assertEquals(0, prepare(home, "--version").exitCode);
        assertEquals(0, prepare(home, "--help").exitCode);
        assertEquals(0, prepare(home, "-r", "streamreader", "-w", "streamwriter").exitCode);
        assertEquals(0, calls(home), "版本号/帮助/模板不该触发下载");
    }

    @Test
    void secondPrepareIsNoop(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "假 mvnw 是 shell 脚本");
        homeWithEngineManifest(home);
        String job = home.resolve("job.json").toString();
        assertEquals(0, prepare(home, job).exitCode);
        BootHomes.Result again = prepare(home, job);
        assertEquals(0, again.exitCode);
        assertEquals(1, calls(home));
        assertFalse(again.output.contains("下载中"), again.output);
    }

    @Test
    void mainJvmRefusesWhenEngineNotReady(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "假 mvnw 是 shell 脚本");
        homeWithEngineManifest(home);
        BootHomes.Result result = BootHomes.runJava(home, BootHomes.coreClasses().toString(),
                home.toString(), home.resolve("job.json").toString());
        assertEquals(ExitCode.FAIL, result.exitCode, result.output);
        assertTrue(result.output.contains("引擎依赖未就绪"), result.output);
        assertEquals(0, calls(home), "正式 JVM 不该自己下载（classpath 已定死）");
    }

    @Test
    void failedPreparePropagatesFailure(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "假 mvnw 是 shell 脚本");
        homeWithEngineManifest(home);
        Files.write(home.resolve("bin").resolve(".mvn").resolve("mvnw"),
                "#!/usr/bin/env bash\nexit 3\n".getBytes(StandardCharsets.UTF_8));
        BootHomes.Result result = prepare(home, home.resolve("job.json").toString());
        assertEquals(ExitCode.FAIL, result.exitCode, result.output);
        assertTrue(result.output.contains("引擎依赖下载失败（exit 3）"), result.output);
        assertTrue(Files.exists(home.resolve("log").resolve("deps").resolve("engine.log")),
                "Maven 输出应落到 log/deps/engine.log");
    }
}