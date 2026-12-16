package com.alibaba.datax.core.boot;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** 轻量版依赖补齐：deps-pom.xml 的 sha256 存进 .deps-ok，清单变了自动重拉。 */
final class Deps {

    private static final java.nio.charset.Charset UTF8 = StandardCharsets.UTF_8;
    private static final int FAILURE_TAIL_LINES = 30;

    private Deps() {
    }

    static boolean ensureEngine(Path home) {
        return ensure(home, home.resolve("lib"), "引擎依赖");
    }

    static boolean ensurePlugin(Path home, String type, String name) {
        return ensure(home, Platform.pluginDir(home, type, name), type + "/" + name + " 依赖");
    }

    /** 引擎依赖是否已就绪（只查标记，不下载）。正式 JVM 的 classpath 在启动时定死。 */
    static boolean engineReady(Path home) {
        Path lib = home.resolve("lib");
        Path pom = lib.resolve("deps-pom.xml");
        if (!Files.isRegularFile(pom)) {
            return true;
        }
        try {
            return markerReady(lib.resolve(".deps-ok"), sha256(pom));
        } catch (Exception e) {
            return false;
        }
    }

    static boolean ensure(Path home, Path dir, String label) {
        Path depsPom = dir.resolve("deps-pom.xml");
        if (!Files.isRegularFile(depsPom)) {
            return true;
        }
        String expected;
        try {
            expected = sha256(depsPom);
        } catch (Exception e) {
            fail(label + "清单读取失败：" + depsPom);
            return false;
        }
        Path marker = dir.resolve(".deps-ok");
        if (markerReady(marker, expected)) {
            return true;
        }
        FileChannel channel = null;
        FileLock lock = null;
        try {
            channel = FileChannel.open(dir.resolve(".deps.lock"), StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE, StandardOpenOption.APPEND);
            // FileLock 是 JVM 级：同一 JVM 内重复锁同一文件会抛异常，这里每目录只锁一次
            lock = channel.lock();
            if (markerReady(marker, expected)) {
                return true;
            }
            Path mvnw = home.resolve("bin").resolve(".mvn")
                    .resolve(Platform.isWindows() ? "mvnw.cmd" : "mvnw");
            if (!Files.isRegularFile(mvnw)) {
                fail("轻量包缺少 Maven Wrapper：" + mvnw);
                return false;
            }
            System.out.println("[DataX] " + label + "下载中…");
            System.out.flush();
            long start = System.nanoTime();
            Path log = logFile(home, dir);
            int exit = runMvnw(home, mvnw, depsPom, log);
            if (exit != 0) {
                fail(label + "下载失败（exit " + exit + "），日志：" + log);
                printTail(log);
                return false;
            }
            writeMarker(marker, expected);
            System.out.println("[DataX] " + label + "就绪 (" + elapsed(start) + ")");
            System.out.flush();
            return true;
        } catch (IOException e) {
            fail(label + "补齐失败：" + e.getMessage());
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(label + "下载被中断");
            return false;
        } finally {
            closeQuietly(lock);
            closeQuietly(channel);
        }
    }

    private static int runMvnw(Path home, Path mvnw, Path depsPom, Path log)
            throws IOException, InterruptedException {
        List<String> command = new ArrayList<String>();
        if (Platform.isWindows()) {
            // CreateProcess 不能直接执行 .cmd；call 让首 token 不是引号，
            // 否则 cmd /c 会剥引号，含空格的安装路径必挂
            command.add("cmd");
            command.add("/c");
            command.add("call");
        }
        command.add(mvnw.toString());
        command.add("-B");
        command.add("-f");
        command.add(depsPom.toString());
        command.add("generate-resources");
        ProcessBuilder builder = new ProcessBuilder(command).directory(home.toFile());
        if (verbose()) {
            builder.inheritIO();
        } else {
            Files.createDirectories(log.getParent());
            builder.redirectErrorStream(true).redirectOutput(log.toFile());
        }
        Process process = builder.start();
        try {
            return process.waitFor();
        } catch (InterruptedException e) {
            process.destroyForcibly();
            throw e;
        }
    }

    /** Maven 输出默认落日志文件，DATAX_DEPS_VERBOSE=1 时直出终端。 */
    private static boolean verbose() {
        String value = System.getenv("DATAX_DEPS_VERBOSE");
        return "1".equals(value) || "true".equalsIgnoreCase(value);
    }

    private static Path logFile(Path home, Path dir) {
        String name = home.relativize(dir).toString().replace('\\', '-').replace('/', '-');
        if ("lib".equals(name)) {
            name = "engine";
        } else if (name.startsWith("plugin-")) {
            name = name.substring("plugin-".length());
        }
        return home.resolve("log").resolve("deps").resolve(name + ".log");
    }

    private static void printTail(Path log) {
        try {
            List<String> lines = Files.readAllLines(log, UTF8);
            int from = Math.max(0, lines.size() - FAILURE_TAIL_LINES);
            for (String line : lines.subList(from, lines.size())) {
                System.err.println("  " + line);
            }
        } catch (Exception ignored) {
            // 日志读不到就不打，错误信息里已经给了路径
        }
    }

    private static String elapsed(long startNanos) {
        return String.format(Locale.ROOT, "%.1fs", (System.nanoTime() - startNanos) / 1e9);
    }

    private static void fail(String message) {
        System.err.println("[DataX] 错误：" + message);
        System.err.flush();
    }

    private static void writeMarker(Path marker, String expected) throws IOException {
        // 同目录写入已被 FileLock 串行化，固定临时名即可
        Path tmp = marker.resolveSibling(".deps-ok.tmp");
        Files.write(tmp, (expected + "\n").getBytes(UTF8));
        try {
            Files.move(tmp, marker, StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, marker, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static boolean markerReady(Path marker, String expected) {
        try {
            return new String(Files.readAllBytes(marker), UTF8).trim().equals(expected);
        } catch (Exception any) {
            return false;
        }
    }

    static String sha256(Path path) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        digest.update(Files.readAllBytes(path));
        StringBuilder sb = new StringBuilder();
        for (byte b : digest.digest()) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // 收尾失败不影响结果
        }
    }
}