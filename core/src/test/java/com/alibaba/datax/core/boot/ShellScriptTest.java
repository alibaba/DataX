package com.alibaba.datax.core.boot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** datax.sh：与 datax.py 输出一致，缺 jar 时报错，prepare 先于正式 JVM。 */
class ShellScriptTest {

    @Test
    void versionMatchesPython(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例，Windows 由 datax.bat 覆盖");
        String python = BootHomes.pythonCommand();
        assumeTrue(python != null, "本机没有 python，跳过对拍");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        BootHomes.Result sh = BootHomes.runLauncher(home, null, "datax.sh", "--version");
        BootHomes.Result py = BootHomes.runLauncher(home, null, "datax.py", "--version");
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
        BootHomes.Result sh = BootHomes.runLauncher(home, null, "datax.sh",
                "-r", "streamreader", "-w", "streamwriter");
        BootHomes.Result py = BootHomes.runLauncher(home, null, "datax.py",
                "-r", "streamreader", "-w", "streamwriter");
        assertEquals(0, sh.exitCode, sh.output);
        assertEquals(py.output, sh.output, "两个入口调同一份 Java，输出应逐字节一致");
    }

    @Test
    void prepareRunsBeforeMainJvm(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        Path stub = BootHomes.stubJava(home);
        BootHomes.Result result = BootHomes.runLauncher(home, stub, "datax.sh", "job.json");
        assertEquals(0, result.exitCode, result.output);
        List<List<String>> calls = BootHomes.invocations(result.output);
        assertEquals(2, calls.size(), "应当先 prepare 再起正式 JVM:\n" + result.output);
        assertTrue(calls.get(0).contains("--prepare-engine"), result.output);
        assertTrue(calls.get(0).contains("job.json"), result.output);
        int prepareCp = calls.get(0).indexOf("-classpath");
        assertTrue(calls.get(0).get(prepareCp + 1).endsWith("datax-core-0.0.1-SNAPSHOT.jar"),
                "prepare 的 classpath 只能有 core jar:\n" + result.output);
        List<String> main = calls.get(1);
        int classpath = main.indexOf("-classpath");
        assertTrue(main.get(classpath + 1).contains("lib/*"),
                "正式 JVM 要用完整的 lib/*:\n" + result.output);
    }

    @Test
    void missingCoreJarIsReported(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        BootHomes.minimalHome(home);
        BootHomes.Result result = BootHomes.runLauncher(home, null, "datax.sh", "--version");
        assertEquals(ExitCode.FAIL, result.exitCode, result.output);
        assertTrue(result.output.contains("缺少引擎 jar"), result.output);
    }

    @Test
    void shellPassesArgumentsVerbatim(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        assertPassthrough(home, "datax.sh");
    }

    @Test
    void pythonPassesArgumentsVerbatim(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "假 java 是 shell 脚本");
        assumeTrue(BootHomes.pythonCommand() != null, "本机没有 python，跳过");
        assertPassthrough(home, "datax.py");
    }

    /** -p 原样透传（#1851）、-j 拆参、-d 追加 jdwp；两个入口同一套断言。 */
    private void assertPassthrough(Path home, String launcher) throws Exception {
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        Path stub = BootHomes.stubJava(home);
        String sql = "-Dsql=select * from t where name = 'a b'";
        BootHomes.Result result = BootHomes.runLauncher(home, stub, launcher,
                "-j", "-Xmx2g -Xms512m", "-p", sql, "--debug", "my job.json");
        assertEquals(0, result.exitCode, result.output);
        List<List<String>> calls = BootHomes.invocations(result.output);
        assertEquals(2, calls.size(), result.output);
        List<String> main = calls.get(1);
        assertTrue(main.contains(sql), "-p 的值必须原样成一个参数:\n" + result.output);
        assertTrue(main.contains("my job.json"), "含空格的作业路径要成一个参数:\n" + result.output);
        assertTrue(main.contains("-Xmx2g") && main.contains("-Xms512m"), result.output);
        assertTrue(main.indexOf("-Xmx1g") < main.indexOf("-Xmx2g"), "默认堆参数要在前:\n" + result.output);
        assertTrue(main.contains("-Xrunjdwp:transport=dt_socket,server=y,address=9999"), result.output);
        assertTrue(main.contains("-Ddatax.home=" + home), result.output);
        assertTrue(calls.get(0).contains(sql), "prepare 也要拿到原样参数:\n" + result.output);
    }

    @Test
    void longOptionWithSeparatedValueIsNotScannedAsFlags(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        Path stub = BootHomes.stubJava(home);
        // 所有取值长选项：分离值以 - 开头时不能被当成 -d/-j（会误开 jdwp 让作业挂住）。
        // 选项清单从 help 派生，新增选项自动纳入。
        java.util.regex.Matcher matcher =
                java.util.regex.Pattern.compile("--([a-z]+)=").matcher(OptionParser.help());
        List<String> flags = new java.util.ArrayList<>();
        while (matcher.find()) {
            flags.add("--" + matcher.group(1));
        }
        assertTrue(flags.size() >= 8, "取值长选项清单异常: " + flags);
        for (String launcher : new String[]{"datax.sh", "datax.py"}) {
            if (launcher.endsWith(".py") && BootHomes.pythonCommand() == null) {
                continue;
            }
            for (String flag : flags) {
                BootHomes.Result result = BootHomes.runLauncher(home, stub, launcher,
                        flag, "-Dx=d", "job.json");
                List<String> main = BootHomes.invocations(result.output).get(1);
                assertTrue(!main.contains("-Xdebug"),
                        launcher + " " + flag + " 的值被当成了 -d:\n" + result.output);
                assertTrue(main.contains("-Dx=d"), result.output);
            }
        }
    }

    @Test
    void shortDebugFlagAndAttachedJvmValue(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        Path stub = BootHomes.stubJava(home);
        BootHomes.Result result = BootHomes.runLauncher(home, stub, "datax.sh",
                "-dj-Xmx3g", "job.json");
        List<String> main = BootHomes.invocations(result.output).get(1);
        assertTrue(main.contains("-Xdebug"), result.output);
        assertTrue(main.contains("-Xmx3g"), result.output);

        BootHomes.Result inline = BootHomes.runLauncher(home, stub, "datax.sh",
                "--jvm=-Xmx4g", "--", "job.json");
        assertTrue(BootHomes.invocations(inline.output).get(1).contains("-Xmx4g"), inline.output);
    }

    @Test
    void repeatedJvmFlagsAllReachCommandLine(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "假 java 是 shell 脚本");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        Path stub = BootHomes.stubJava(home);
        for (String launcher : new String[]{"datax.sh", "datax.py"}) {
            if (launcher.endsWith(".py") && BootHomes.pythonCommand() == null) {
                continue;
            }
            BootHomes.Result result = BootHomes.runLauncher(home, stub, launcher,
                    "-j", "-Xmx2g", "--jvm=-Xms1g", "-j-Xss512k", "job.json");
            List<String> main = BootHomes.invocations(result.output).get(1);
            assertTrue(main.contains("-Xmx2g") && main.contains("-Xms1g") && main.contains("-Xss512k"),
                    launcher + " 重复 -j 应全部上命令行:\n" + result.output);
        }
    }

    @Test
    void jvmValueWithGlobIsNotExpanded(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        Path stub = BootHomes.stubJava(home);
        BootHomes.Result result = BootHomes.runLauncher(home, stub, "datax.sh",
                "-j", "-Xmx2g *", "job.json");
        List<String> main = BootHomes.invocations(result.output).get(1);
        assertTrue(main.contains("*"), "-j 值里的裸 * 不该被展开成文件名:\n" + result.output);
    }

    @Test
    void prepareFailureStopsLauncherAndPropagatesExitCode(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "假 java 是 shell 脚本");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        Path stub = BootHomes.failingPrepareJava(home);
        for (String launcher : new String[]{"datax.sh", "datax.py"}) {
            if (launcher.endsWith(".py") && BootHomes.pythonCommand() == null) {
                continue;
            }
            BootHomes.Result result = BootHomes.runLauncher(home, stub, launcher, "job.json");
            assertEquals(3, result.exitCode, launcher + " 应透传 prepare 的退出码:\n" + result.output);
            assertEquals(1, BootHomes.invocations(result.output).size(),
                    launcher + " prepare 失败后不该再起正式 JVM:\n" + result.output);
        }
    }

    @Test
    void jvmValueLookingLikeDebugFlagIsNotMistakenForDebug(@TempDir Path home) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        BootHomes.minimalHome(home);
        BootHomes.coreJar(home);
        Path stub = BootHomes.stubJava(home);
        BootHomes.Result result = BootHomes.runLauncher(home, stub, "datax.sh",
                "-j", "-Xmx2g", "-p", "-Dx=d", "job.json");
        List<String> main = BootHomes.invocations(result.output).get(1);
        assertTrue(!main.contains("-Xdebug"), "-p 的值不该被当成 -d:\n" + result.output);
        assertTrue(main.contains("-Dx=d"), result.output);
    }

    @Test
    void spaceInPathAndSymlinkInvocation(@TempDir Path dir) throws Exception {
        assumeTrue(!BootHomes.isWindows(), "bash 脚本用例");
        Path home = BootHomes.minimalHome(dir.resolve("with space"));
        BootHomes.coreJar(home);
        BootHomes.Result result = BootHomes.runLauncher(home, null, "datax.sh", "--version");
        assertEquals(0, result.exitCode, result.output);
        assertTrue(result.output.trim().startsWith("DATAX-OPENSOURCE-"), result.output);

        Path link = dir.resolve("datax-link");
        java.nio.file.Files.createSymbolicLink(link, home.resolve("bin").resolve("datax.sh"));
        BootHomes.Result viaLink = BootHomes.run(dir,
                Arrays.asList("bash", link.toString(), "--version"), 120);
        assertEquals(0, viaLink.exitCode, viaLink.output);
        assertEquals(result.output.trim(), viaLink.output.trim());
    }
}