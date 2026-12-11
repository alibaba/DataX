package com.alibaba.datax.core.launcher;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * 启动脚本拼 java 命令的单元测试：{@code -p} 传入的内容必须原样成为一个 JVM 参数。
 *
 * <p>直接把 {@code core/src/main/bin/datax.py} 里的拼装逻辑跑起来看结果，
 * 避免"用字符串拼命令再交给 shell"把 SQL 里的引号吃掉（issue #1851）。
 */
@DisplayName("DataX 启动脚本命令行拼装测试")
class DataXLauncherCommandTest {

    private static final Path BIN_DIR = Paths.get("src", "main", "bin").toAbsolutePath();

    @Test
    @DisplayName("SQL 里的单引号和空格原样保留在同一个参数里")
    void sqlKeepsQuotesAndSpaces() throws Exception {
        List<String> command = buildCommand("-Dsql=select 'asd' as p from t_probe", "/tmp/job.json");
        assertTrue(command.contains("-Dsql=select 'asd' as p from t_probe"),
                "SQL 应当原样传给 JVM，实际命令: " + command);
    }

    @Test
    @DisplayName("多个 -D 参数各自成为一个参数")
    void multipleParamsAreSplit() throws Exception {
        List<String> command = buildCommand(
                "-DtableName=your-table-name -DcolumnName=your-column-name", "/tmp/job.json");
        assertTrue(command.contains("-DtableName=your-table-name"), "实际命令: " + command);
        assertTrue(command.contains("-DcolumnName=your-column-name"), "实际命令: " + command);
    }

    @Test
    @DisplayName("SQL 里的负数不会被当成新的参数")
    void negativeNumberStaysInValue() throws Exception {
        List<String> command = buildCommand("-Dsql=select -1 as p from t_probe", "/tmp/job.json");
        assertTrue(command.contains("-Dsql=select -1 as p from t_probe"), "实际命令: " + command);
    }

    @Test
    @DisplayName("作业路径原样传给 java")
    void jobPathIsKeptAsOneArgument() throws Exception {
        List<String> command = buildCommand("-Dsql=select 1", "/tmp/my job.json");
        assertTrue(command.contains("/tmp/my job.json"), "实际命令: " + command);
    }

    private static List<String> buildCommand(String params, String jobPath) throws IOException {
        String python = findPython();
        assumeTrue(python != null, "本机没有 python3，跳过启动脚本命令行测试");

        String script = "import sys, json\n"
                + "sys.path.insert(0, sys.argv[1])\n"
                + "import datax\n"
                + "from optparse import Values\n"
                + "opts = Values()\n"
                + "opts.jvmParameters = None\n"
                + "opts.remoteDebug = False\n"
                + "opts.loglevel = 'info'\n"
                + "opts.mode = 'standalone'\n"
                + "opts.jobid = '-1'\n"
                + "opts.params = sys.argv[2]\n"
                + "print(json.dumps(datax.buildJavaCommand(opts, [sys.argv[3]])))\n";

        ProcessBuilder builder = new ProcessBuilder(python, "-c", script,
                BIN_DIR.toString(), params, jobPath);
        builder.redirectErrorStream(true);
        Process process = builder.start();
        String output = readAll(process.getInputStream());
        try {
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "执行 datax.py 超时");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        assertEquals(0, process.exitValue(), "执行 datax.py 失败:\n" + output);

        JSONArray command = JSON.parseArray(output.trim().substring(output.indexOf('[')));
        List<String> result = new java.util.ArrayList<>();
        for (int i = 0; i < command.size(); i++) {
            result.add(command.getString(i));
        }
        return result;
    }

    private static String findPython() {
        for (String candidate : new String[]{"python3", "python"}) {
            try {
                Process process = new ProcessBuilder(candidate, "--version")
                        .redirectErrorStream(true).start();
                if (process.waitFor(30, TimeUnit.SECONDS) && process.exitValue() == 0) {
                    return candidate;
                }
            } catch (IOException | InterruptedException ignored) {
                // 继续尝试下一个候选
            }
        }
        return null;
    }

    private static String readAll(InputStream in) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        byte[] chunk = new byte[8192];
        int read;
        while ((read = in.read(chunk)) != -1) {
            buffer.write(chunk, 0, read);
        }
        return new String(buffer.toByteArray(), StandardCharsets.UTF_8);
    }
}
