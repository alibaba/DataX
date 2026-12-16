package com.alibaba.datax.core.boot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * datax.sh 的两件事：
 * 1. 与 datax.py 行为对齐（版本号、模板 JSON）；
 * 2. 只做机械取值——用假 java 把收到的参数逐个打出来，验证 -j 拆成多个 JVM 参数、
 *    -d 追加调试参数、-p 的空格与单引号原样透传（issue #1851）。
 */
class ShellScriptTest {

    private Path stubJava(Path dir) throws Exception {
        Path bin = Files.createDirectories(dir.resolve("stub-bin"));
        Path java = bin.resolve("java");
        Files.write(java, ("#!/usr/bin/env bash\n"
                + "for a in \"$@\"; do printf '%s\\n' \"$a\"; done\n")
                .getBytes(StandardCharsets.UTF_8));
        java.toFile().setExecutable(true);
        return bin;
    }

    private BootHomes.Result runScript(Path home, Path pathPrefix, String... args) throws Exception {
        List<String> command = new ArrayList<>();
        command.add("bash");
        command.add(home.resolve("bin").resolve("datax.sh").toString());
        command.addAll(Arrays.asList(args));
        ProcessBuilder builder = new ProcessBuilder(command)
                .directory(home.toFile())
                .redirectErrorStream(true);
        builder.environment().remove("JAVA_HOME");
        String javaBin = System.getProperty("java.home") + File.separator + "bin";
        String path = (pathPrefix == null ? "" : pathPrefix + File.pathSeparator)
                + javaBin + File.pathSeparator + builder.environment().getOrDefault("PATH", "");
        builder.environment().put("PATH", path);
        Process process = builder.start();
        String output = BootHomes.readAll(process.getInputStream());
        assertTrue(process.waitFor(120, java.util.concurrent.TimeUnit.SECONDS), "datax.sh 超时");
        return new BootHomes.Result(process.exitValue(), output);
    }

    @Test
    void versionMatchesPython(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例，Windows 由 datax.bat 覆盖");
        String python = BootHomes.pythonCommand();
        assumeTrue(python != null, "本机没有 python，跳过对拍");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        BootHomes.Result sh = runScript(home, null, "--version");
        BootHomes.Result py = BootHomes.run(home, Arrays.asList(
                python, home.resolve("bin").resolve("datax.py").toString(), "--version"), 120);
        assertEquals(0, sh.exitCode, sh.output);
        assertEquals(py.output.trim(), sh.output.trim());
    }

    @Test
    void templateJsonMatchesPython(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        String python = BootHomes.pythonCommand();
        assumeTrue(python != null, "本机没有 python，跳过对拍");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        BootHomes.installTemplate(home, "reader", "streamreader");
        BootHomes.installTemplate(home, "writer", "streamwriter");
        BootHomes.Result sh = runScript(home, null, "-r", "streamreader", "-w", "streamwriter");
        BootHomes.Result py = BootHomes.run(home, Arrays.asList(python,
                home.resolve("bin").resolve("datax.py").toString(),
                "-r", "streamreader", "-w", "streamwriter"), 120);
        assertEquals(0, sh.exitCode, sh.output);
        assertEquals(jsonPart(py.output), jsonPart(sh.output), "模板 JSON 与 datax.py 不一致");
    }

    private String jsonPart(String output) {
        // 不能拿第一个 '{'：指引行里的 {DATAX_HOME} 也是花括号。取独占一行的那个。
        int start = output.indexOf("\n{\n");
        return start < 0 ? "" : output.substring(start + 1).trim();
    }

    @Test
    void jvmParametersAreSplitAndParamsArePassedVerbatim(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        Path stub = stubJava(home);
        String sql = "-Dsql=select * from t where name = 'a b'";
        BootHomes.Result result = runScript(home, stub,
                "-j", "-Xmx2g -Xms512m", "-p", sql, "job.json");
        assertEquals(0, result.exitCode, result.output);
        List<String> lines = Arrays.asList(result.output.split("\\R"));
        assertTrue(lines.contains("-Xmx2g"), result.output);
        assertTrue(lines.contains("-Xms512m"), result.output);
        assertTrue(lines.contains(sql), "-p 的值必须原样成一个参数:\n" + result.output);
        assertTrue(lines.contains("job.json"), result.output);
        assertTrue(lines.contains("-Ddatax.home=" + home), result.output);
        assertTrue(lines.contains("com.alibaba.datax.core.boot.Bootstrap"), result.output);
        // 默认堆参数在用户 -j 之前，JVM 取最后一个
        assertTrue(lines.indexOf("-Xmx1g") < lines.indexOf("-Xmx2g"), result.output);
        // 引导 classpath 只有 core jar
        int classpath = lines.indexOf("-classpath");
        assertTrue(classpath >= 0 && lines.get(classpath + 1).endsWith("datax-core-0.0.1-SNAPSHOT.jar"),
                result.output);
    }

    @Test
    void debugFlagAddsJdwpAsSingleArgument(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        Path stub = stubJava(home);
        BootHomes.Result result = runScript(home, stub, "--debug", "job.json");
        List<String> lines = Arrays.asList(result.output.split("\\R"));
        assertTrue(lines.contains("-Xrunjdwp:transport=dt_socket,server=y,address=9999"), result.output);
        assertTrue(lines.contains("-Xdebug"), result.output);
    }

    @Test
    void combinedShortClusterIsHandled(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        Path stub = stubJava(home);
        BootHomes.Result result = runScript(home, stub, "-dj", "-Xmx3g", "job.json");
        List<String> lines = Arrays.asList(result.output.split("\\R"));
        assertTrue(lines.contains("-Xmx3g"), result.output);
        assertTrue(lines.contains("-Xdebug"), result.output);
        assertTrue(lines.contains("-dj"), "原始参数仍要原样递给 Java:\n" + result.output);
    }

    @Test
    void jvmValueLookingLikeDebugFlagIsNotMistakenForDebug(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        Path stub = stubJava(home);
        BootHomes.Result result = runScript(home, stub, "-j", "-Xmx2g", "-p", "-Dx=d", "job.json");
        List<String> lines = Arrays.asList(result.output.split("\\R"));
        assertFalse(lines.contains("-Xdebug"), "-p 的值不该被当成 -d:\n" + result.output);
        assertTrue(lines.contains("-Dx=d"), result.output);
    }

    @Test
    void missingCoreJarIsReported(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        BootHomes.minimalHome(home);
        BootHomes.Result result = runScript(home, null, "--version");
        assertEquals(ExitCode.FAIL, result.exitCode, result.output);
        assertTrue(result.output.contains("缺少引擎 jar"), result.output);
    }
}