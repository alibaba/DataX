package com.alibaba.datax.core.boot;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.Charset;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;

/**
 * 轻量版依赖补齐，对齐 datax.py 的 ensureDeps / ensureEngineDeps / ensureOnePluginDeps。
 *
 * <p>目录下有构建期生成的 deps-pom.xml 才需要下载；全量包与零三方依赖的插件没有该文件，
 * 直接跳过。.deps-ok 存 deps-pom.xml 的 sha256，清单变了自动重拉；下载只增不删。
 *
 * <p>与 py 的实现差异（行为等价）：锁用 {@link FileChannel#lock()} 一套替掉
 * fcntl + msvcrt 两套；mvnw 用 {@link ProcessBuilder}（不是 Runtime.exec(String)，
 * 后者按空格切分会把含空格的路径打散）。
 *
 * <p>注意 FileLock 是 <b>JVM 级</b>：同一 JVM 内对同一文件重复加锁会抛
 * OverlappingFileLockException。当前 warmup 与作业路径都是串行、每个目录只锁一次。
 */
final class Deps {

    private static final Charset UTF8 = Charset.forName("UTF-8");

    private Deps() {
    }

    static boolean ensureEngine(Path home) {
        return ensure(home, home.resolve("lib"), "引擎 lib");
    }

    static boolean ensurePlugin(Path home, String type, String name) {
        return ensure(home, JobConfig.pluginDir(home, type, name), "插件 " + type + "/" + name);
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
            System.err.println("[Error] 读取依赖清单失败：" + depsPom + "（" + e.getMessage() + "）");
            return false;
        }
        Path marker = dir.resolve(".deps-ok");
        if (markerReady(marker, expected)) {
            return true;
        }
        Path lockFile = dir.resolve(".deps.lock");
        FileChannel channel = null;
        FileLock lock = null;
        try {
            channel = FileChannel.open(lockFile, StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE, StandardOpenOption.APPEND);
            lock = channel.lock();
            if (markerReady(marker, expected)) {
                return true;
            }
            System.out.println("[DataX] " + label + " 首次运行（或依赖清单已更新），正在通过 mvnw 下载依赖...");
            // inheritIO 的子进程直接写终端，而 System.out 有缓冲：先 flush 保证提示在前
            System.out.flush();
            Path mvnw = home.resolve("bin").resolve(".mvn")
                    .resolve(Platform.isWindows() ? "mvnw.cmd" : "mvnw");
            if (!Files.isRegularFile(mvnw)) {
                System.err.println("[Error] 轻量版缺少 Maven Wrapper：" + mvnw);
                return false;
            }
            List<String> command = new ArrayList<String>();
            if (Platform.isWindows()) {
                // CreateProcess 不能直接执行 .cmd，必须经 cmd /c（与 py 一致）
                command.add("cmd");
                command.add("/c");
            }
            command.add(mvnw.toString());
            command.add("-B");
            command.add("-f");
            command.add(depsPom.toString());
            command.add("generate-resources");
            int exit;
            try {
                exit = new ProcessBuilder(command)
                        .directory(home.toFile())
                        .inheritIO()
                        .start()
                        .waitFor();
            } catch (IOException e) {
                System.err.println("[Error] " + label + " 依赖下载失败：" + e.getMessage());
                return false;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                System.err.println("[Error] " + label + " 依赖下载被中断。");
                return false;
            }
            if (exit != 0) {
                System.err.println("[Error] " + label + " 依赖下载失败（exit " + exit
                        + "）。请检查网络与 Maven 镜像；离线环境请改用完整版 release。");
                return false;
            }
            writeMarker(marker, expected);
            System.out.println("[DataX] " + label + " 依赖就绪。");
            System.out.flush();
            return true;
        } catch (IOException e) {
            System.err.println("[Error] " + label + " 依赖补齐失败：" + e.getMessage());
            return false;
        } finally {
            closeQuietly(lock);
            closeQuietly(channel);
        }
    }

    private static void writeMarker(Path marker, String expected) throws IOException {
        Path tmp = marker.resolveSibling(".deps-ok.tmp." + pid());
        Files.write(tmp, (expected + "\n").getBytes(UTF8));
        try {
            Files.move(tmp, marker, StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, marker, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    /** JDK 8 没有 ProcessHandle，用 RuntimeMXBean 的 name（pid@host）做临时文件名。 */
    private static String pid() {
        String name = java.lang.management.ManagementFactory.getRuntimeMXBean().getName();
        int at = name.indexOf('@');
        return at > 0 ? name.substring(0, at) : name;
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