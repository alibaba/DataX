package com.alibaba.datax.core.boot;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;

/** 测试公用：拼最小 DATAX_HOME、打 jar、跑子进程。 */
final class BootHomes {

    private BootHomes() {
    }

    static final class Result {
        final int exitCode;
        final String output;

        Result(int exitCode, String output) {
            this.exitCode = exitCode;
            this.output = output;
        }
    }

    /** core 的编译产物目录（surefire 的工作目录是 core 模块）。 */
    static Path coreClasses() {
        return Paths.get("target", "classes").toAbsolutePath();
    }

    static Path binSource(String name) {
        return Paths.get("src", "main", "bin", name).toAbsolutePath();
    }

    /** 只带 bin/conf 的最小 home；lib 由调用方按需填。 */
    static Path minimalHome(Path home) throws IOException {
        Files.createDirectories(home.resolve("bin"));
        Path conf = Files.createDirectories(home.resolve("conf"));
        Files.copy(Paths.get("src/main/conf/core.json"), conf.resolve("core.json"));
        Files.copy(Paths.get("src/main/conf/logback.xml"), conf.resolve("logback.xml"));
        Files.copy(binSource("datax.sh"), home.resolve("bin").resolve("datax.sh"));
        Files.copy(binSource("datax.bat"), home.resolve("bin").resolve("datax.bat"));
        Files.copy(binSource("datax.py"), home.resolve("bin").resolve("datax.py"));
        home.resolve("bin").resolve("datax.sh").toFile().setExecutable(true);
        return home;
    }

    /** 把 core 的 classes 打成 lib/datax-core-0.0.1-SNAPSHOT.jar（脚本按这个名字找）。 */
    static Path coreJar(Path home) throws IOException {
        Path lib = Files.createDirectories(home.resolve("lib"));
        Path jar = lib.resolve("datax-core-0.0.1-SNAPSHOT.jar");
        zipDirectory(coreClasses(), jar);
        return jar;
    }

    static void installTemplate(Path home, String type, String module) throws IOException {
        Path dir = Files.createDirectories(home.resolve("plugin").resolve(type).resolve(module));
        Path source = Paths.get("..", module, "src", "main", "resources", "plugin_job_template.json");
        Files.copy(source, dir.resolve("plugin_job_template.json"));
    }

    static void zipDirectory(Path directory, Path jar) throws IOException {
        try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(jar))) {
            List<Path> files = new ArrayList<>();
            collect(directory, files);
            for (Path file : files) {
                out.putNextEntry(new ZipEntry(directory.relativize(file).toString().replace('\\', '/')));
                Files.copy(file, out);
                out.closeEntry();
            }
        }
    }

    private static void collect(Path dir, List<Path> files) throws IOException {
        try (java.util.stream.Stream<Path> stream = Files.list(dir)) {
            for (Path path : (Iterable<Path>) stream::iterator) {
                if (Files.isDirectory(path)) {
                    collect(path, files);
                } else {
                    files.add(path);
                }
            }
        }
    }

    static String javaCommand() {
        return Paths.get(System.getProperty("java.home"), "bin", "java").toString();
    }

    /** 跑子进程；输出落临时文件，否则子进程不关 stdout 时 waitFor 的超时形同虚设。 */
    static Result run(Path workDir, List<String> command, long timeoutSeconds) throws Exception {
        return run(workDir, null, command, timeoutSeconds);
    }

    static Result run(Path workDir, Path pathPrefix, List<String> command, long timeoutSeconds)
            throws Exception {
        Path out = Files.createTempFile("datax-boot-", ".log");
        try {
            ProcessBuilder builder = new ProcessBuilder(command)
                    .directory(workDir.toFile())
                    .redirectErrorStream(true)
                    .redirectOutput(out.toFile());
            String javaBin = Paths.get(System.getProperty("java.home"), "bin").toString();
            String path = (pathPrefix == null ? "" : pathPrefix + File.pathSeparator)
                    + javaBin + File.pathSeparator + builder.environment().getOrDefault("PATH", "");
            builder.environment().put("PATH", path);
            builder.environment().remove("JAVA_HOME");
            Process process = builder.start();
            if (!process.waitFor(timeoutSeconds, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new IllegalStateException("子进程超时：" + command + "\n"
                        + new String(Files.readAllBytes(out), StandardCharsets.UTF_8));
            }
            return new Result(process.exitValue(),
                    new String(Files.readAllBytes(out), StandardCharsets.UTF_8));
        } finally {
            Files.deleteIfExists(out);
        }
    }

    static Result runJava(Path workDir, String classpath, String dataxHome, String... args)
            throws Exception {
        List<String> command = new ArrayList<>(Arrays.asList(
                javaCommand(), "-Dfile.encoding=UTF-8"));
        if (dataxHome != null) {
            command.add("-Ddatax.home=" + dataxHome);
        }
        command.add("-classpath");
        command.add(classpath);
        command.add("com.alibaba.datax.core.boot.Bootstrap");
        command.addAll(Arrays.asList(args));
        return run(workDir, command, 120);
    }

    static String readAll(InputStream in) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        byte[] chunk = new byte[8192];
        int read;
        while ((read = in.read(chunk)) != -1) {
            buffer.write(chunk, 0, read);
        }
        return new String(buffer.toByteArray(), StandardCharsets.UTF_8);
    }

    static String readZipEntry(Path jar, String entry) throws IOException {
        try (ZipFile zip = new ZipFile(jar.toFile())) {
            Enumeration<? extends ZipEntry> entries = zip.entries();
            while (entries.hasMoreElements()) {
                ZipEntry candidate = entries.nextElement();
                if (entry.equals(candidate.getName())) {
                    return readAll(zip.getInputStream(candidate));
                }
            }
        }
        return null;
    }

    static String pythonCommand() {
        for (String candidate : new String[]{"python3", "python"}) {
            try {
                Process process = new ProcessBuilder(candidate, "--version")
                        .redirectErrorStream(true).start();
                if (process.waitFor(30, TimeUnit.SECONDS) && process.exitValue() == 0) {
                    return candidate;
                }
            } catch (Exception ignored) {
                // 换下一个候选
            }
        }
        return null;
    }

    static boolean isWindows() {
        return System.getProperty("os.name", "").toLowerCase().contains("win");
    }

    /** 假 mvnw：只记调用次数，按 exitCode 退出。 */
    static Path fakeMvnw(Path home, int exitCode) throws IOException {
        Path wrapper = Files.createDirectories(home.resolve("bin").resolve(".mvn"));
        Path mvnw = wrapper.resolve("mvnw");
        Path counter = home.resolve("mvnw-calls.txt");
        Files.write(mvnw, ("#!/usr/bin/env bash\n"
                + "echo call >> \"" + counter + "\"\n"
                + "exit " + exitCode + "\n").getBytes(StandardCharsets.UTF_8));
        mvnw.toFile().setExecutable(true);
        return counter;
    }

    static int mvnwCalls(Path counter) throws IOException {
        return Files.exists(counter) ? Files.readAllLines(counter, StandardCharsets.UTF_8).size() : 0;
    }

    /** 假 java：把每次调用的参数逐行打出，调用之间用 === 分隔。 */
    static Path stubJava(Path dir) throws IOException {
        Path bin = Files.createDirectories(dir.resolve("stub-bin"));
        Path java = bin.resolve("java");
        Files.write(java, ("#!/usr/bin/env bash\n"
                + "echo '==='\n"
                + "for a in \"$@\"; do printf '%s\\n' \"$a\"; done\n")
                .getBytes(StandardCharsets.UTF_8));
        java.toFile().setExecutable(true);
        return bin;
    }

    /** 跑启动脚本（datax.sh / datax.py），PATH 里可选前置假 java。 */
    static Result runLauncher(Path home, Path pathPrefix, String launcher, String... args)
            throws Exception {
        List<String> command = new ArrayList<>();
        command.add(launcher.endsWith(".py") ? pythonCommand() : "bash");
        command.add(home.resolve("bin").resolve(launcher).toString());
        command.addAll(Arrays.asList(args));
        return run(home, pathPrefix, command, 120);
    }

    /** prepare 步失败（exit 3）的假 java：验证脚本透传退出码且不再起正式 JVM。 */
    static Path failingPrepareJava(Path dir) throws IOException {
        Path bin = Files.createDirectories(dir.resolve("stub-fail-bin"));
        Path java = bin.resolve("java");
        Files.write(java, ("#!/usr/bin/env bash\n"
                + "echo '==='\n"
                + "for a in \"$@\"; do\n"
                + "  if [ \"$a\" = \"--prepare-engine\" ]; then exit 3; fi\n"
                + "done\n").getBytes(StandardCharsets.UTF_8));
        java.toFile().setExecutable(true);
        return bin;
    }

    /** 假 java 的输出按调用拆分（第一次是 prepare，最后一次是正式 JVM）。 */
    static List<List<String>> invocations(String stubOutput) {
        List<List<String>> result = new ArrayList<>();
        List<String> current = null;
        for (String line : stubOutput.split("\\R")) {
            if ("===".equals(line)) {
                current = new ArrayList<>();
                result.add(current);
            } else if (current != null) {
                current.add(line);
            }
        }
        return result;
    }
}