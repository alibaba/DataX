package com.alibaba.datax.testsupport.containers;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.channels.FileLock;

/**
 * MongoDB TLS 集成测试的公共夹具：拉起"只接受 TLS 连接"的 mongod，并对外提供证书库路径。
 *
 * <p>证书夹具位于 {@code datax-test-support/test-resources/mongo-tls/}（本模块目录下，
 * 不进 classpath，避免生成的私钥被打进 jar），由该目录下的 {@code generate.sh} 生成。
 * 夹具不入库（内含私钥，提交会被 GitHub 私钥扫描拦截），因此这里在缺失时自动执行
 * {@code generate.sh}，让第一次运行测试的人不需要额外步骤。</p>
 *
 * <p>夹具通过 {@code user.dir} 向上查找仓库根目录定位（根目录下存在
 * {@code datax-test-support/test-resources/mongo-tls}），因此要求以仓库内模块（或其子目录）
 * 为工作目录运行测试——Maven Surefire 的默认工作目录正是模块目录。</p>
 */
public final class MongoTlsFixtures {

    /**
     * 与其它 MongoDB 集成测试一致固定 mongo:4.4：插件依赖的 mongo-java-driver 3.2.2
     * 只支持到 wire version 4，MongoDB 5.0+ 会在握手阶段拒绝。
     */
    public static final String MONGO_IMAGE = "mongo:4.4";

    /**
     * 证书库口令，与 {@code generate.sh} 中的 PASSWORD 保持一致。
     */
    public static final String STORE_PASSWORD = "changeit";

    /** 夹具目录相对仓库根目录的路径。 */
    private static final String FIXTURE_RELATIVE_PATH = "datax-test-support/test-resources/mongo-tls";

    /**
     * 生成脚本的必产文件；任一缺失即视为夹具不完整，需要重新生成。
     */
    private static final String[] REQUIRED_FILES = {
            "ca.jks", "client.jks", "server.pem", "ca.crt"
    };

    private static File fixtureDir;

    private MongoTlsFixtures() {
    }

    /**
     * 启动只接受 TLS 的 mongod。
     *
     * <p>{@code --tlsAllowConnectionsWithoutCertificates} 是 no-authentication 与
     * client-authentication 两种模式能连通的前提：这两种模式下客户端不提交证书。</p>
     */
    public static GenericContainer<?> newTlsContainer() {
        return new GenericContainer<>(DockerImageName.parse(MONGO_IMAGE))
                .withExposedPorts(27017)
                .withCopyFileToContainer(MountableFile.forHostPath(fixturePath("server.pem")), "/certs/server.pem")
                .withCopyFileToContainer(MountableFile.forHostPath(fixturePath("ca.crt")), "/certs/ca.crt")
                .withCommand(
                        "--tlsMode", "requireTLS",
                        "--tlsCertificateKeyFile", "/certs/server.pem",
                        "--tlsCAFile", "/certs/ca.crt",
                        "--tlsAllowConnectionsWithoutCertificates")
                // mongod 打印该日志时才开始接受连接，避免驱动过早连接
                .waitingFor(Wait.forLogMessage(".*Waiting for connections.*", 1));
    }

    /**
     * 证书/证书库夹具的绝对路径。
     *
     * @param fileName 例如 {@code ca.jks}、{@code client.jks}、{@code server.pem}
     */
    public static String fixturePath(String fileName) {
        File file = new File(fixtureDir(), fileName);
        if (!file.isFile()) {
            throw new IllegalStateException("TLS 夹具缺失: " + file.getAbsolutePath());
        }
        return file.getAbsolutePath();
    }

    private static synchronized File fixtureDir() {
        if (fixtureDir != null) {
            return fixtureDir;
        }
        File dir = new File(System.getProperty("user.dir", ".")).getAbsoluteFile();
        while (dir != null) {
            File candidate = new File(dir, FIXTURE_RELATIVE_PATH);
            if (candidate.isDirectory()) {
                ensureFixtures(candidate);
                fixtureDir = candidate;
                return candidate;
            }
            dir = dir.getParentFile();
        }
        throw new IllegalStateException("从当前工作目录向上找不到 " + FIXTURE_RELATIVE_PATH
                + "，请从仓库内运行测试");
    }

    /**
     * 夹具缺失或不完整时执行 generate.sh。需要 openssl 与 keytool（JDK 自带）。
     *
     * <p>多个模块共用同一个夹具目录，CI 的 {@code mvn -T 1C} 与本地并行跑模块时
     * 两个 JVM 会同时发现夹具缺失。{@code generate.sh} 内部先删后建（{@code rm -f ca.jks} 等），
     * 并发执行会互相删掉对方刚写出的文件，因此这里用文件锁串行化，并在拿到锁后重新检查一次
     * 夹具是否已被别的进程生成好。</p>
     */
    private static void ensureFixtures(File dir) {
        if (fixturesComplete(dir)) {
            return;
        }

        File script = new File(dir, "generate.sh");
        if (!script.isFile()) {
            throw new IllegalStateException("TLS 夹具缺失且找不到生成脚本: " + script.getAbsolutePath());
        }

        // 锁文件放在夹具目录外的临时目录，避免被 generate.sh 的 rm 与 .gitignore 之外的通配影响
        File lockFile = new File(System.getProperty("java.io.tmpdir"),
                "datax-mongo-tls-fixtures-" + Integer.toHexString(dir.getAbsolutePath().hashCode()) + ".lock");
        RandomAccessFileLock lock = new RandomAccessFileLock(lockFile);
        try {
            lock.acquire();
            // 双重检查：可能已经有别的进程（另一个模块的测试）在等锁期间把夹具生成好了
            if (fixturesComplete(dir)) {
                return;
            }
            runGenerateScript(dir, script);
        } finally {
            lock.release();
        }

        if (!fixturesComplete(dir)) {
            throw new IllegalStateException("执行 generate.sh 后 TLS 夹具仍不完整，目录: " + dir.getAbsolutePath());
        }
    }

    private static boolean fixturesComplete(File dir) {
        for (String name : REQUIRED_FILES) {
            if (!new File(dir, name).isFile()) {
                return false;
            }
        }
        return true;
    }

    private static void runGenerateScript(File dir, File script) {
        ProcessBuilder builder = new ProcessBuilder("bash", script.getAbsolutePath());
        builder.directory(dir);
        builder.redirectErrorStream(true);
        try {
            Process process = builder.start();
            String output = readAll(process.getInputStream());
            int exitCode = process.waitFor();
            if (exitCode != 0) {
                throw new IllegalStateException("生成 TLS 夹具失败（exit=" + exitCode + "）: " + output);
            }
        } catch (IOException e) {
            throw new IllegalStateException("无法执行 TLS 夹具生成脚本: " + script.getAbsolutePath(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("生成 TLS 夹具时被中断", e);
        }
    }

    /**
     * 跨进程文件锁的极简封装：{@link FileLock} 是 JVM 级的，同一主机上的两个 Maven 模块
     * 是两个独立 JVM，必须靠文件锁互斥。
     */
    private static final class RandomAccessFileLock {

        private final File file;
        private RandomAccessFile handle;
        private FileLock lock;

        private RandomAccessFileLock(File file) {
            this.file = file;
        }

        private void acquire() {
            try {
                handle = new RandomAccessFile(file, "rw");
                lock = handle.getChannel().lock();
            } catch (IOException e) {
                throw new IllegalStateException("无法获取 TLS 夹具生成锁: " + file.getAbsolutePath(), e);
            }
        }

        private void release() {
            try {
                if (lock != null && lock.isValid()) {
                    lock.release();
                }
            } catch (IOException e) {
                // 解锁失败不影响测试结果，最多让后续进程多等一会儿
            } finally {
                lock = null;
                if (handle != null) {
                    try {
                        handle.close();
                    } catch (IOException e) {
                        // 同上
                    }
                    handle = null;
                }
            }
        }
    }

    private static String readAll(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[4096];
        int read;
        while ((read = in.read(buffer)) != -1) {
            out.write(buffer, 0, read);
        }
        return new String(out.toByteArray(), "UTF-8");
    }
}