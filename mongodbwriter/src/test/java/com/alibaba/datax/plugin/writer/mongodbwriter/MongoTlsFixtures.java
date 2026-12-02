package com.alibaba.datax.plugin.writer.mongodbwriter;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;

/**
 * TLS 集成测试的公共夹具：拉起"只接受 TLS 连接"的 mongod，并对外提供证书库路径。
 *
 * <p>证书夹具位于仓库根目录 {@code test-resources/mongo-tls/}，由该目录下的
 * {@code generate.sh} 生成，reader 与 writer 两个模块共用同一份。夹具不入库（内含私钥，
 * 提交会被 GitHub 私钥扫描拦截），因此这里在缺失时自动执行 {@code generate.sh}，
 * 让第一次运行测试的人不需要额外步骤。</p>
 *
 * <p>夹具通过 {@code user.dir} 向上查找仓库根目录定位，因此要求以模块（或其子目录）为工作目录
 * 运行测试——Maven Surefire 的默认工作目录正是模块目录。</p>
 */
final class MongoTlsFixtures {

    /**
     * 与其它 MongoDB 集成测试一致固定 mongo:4.4：插件依赖的 mongo-java-driver 3.2.2
     * 只支持到 wire version 4，MongoDB 5.0+ 会在握手阶段拒绝。
     */
    private static final String MONGO_IMAGE = "mongo:4.4";

    /**
     * 证书库口令，与 {@code generate.sh} 中的 PASSWORD 保持一致。
     */
    static final String STORE_PASSWORD = "changeit";

    private static final String FIXTURE_DIR_NAME = "mongo-tls";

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
    static GenericContainer<?> newTlsContainer() {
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
    static String fixturePath(String fileName) {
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
            File candidate = new File(new File(dir, "test-resources"), FIXTURE_DIR_NAME);
            if (candidate.isDirectory()) {
                ensureFixtures(candidate);
                fixtureDir = candidate;
                return fixtureDir;
            }
            dir = dir.getParentFile();
        }
        throw new IllegalStateException("从当前工作目录向上找不到 test-resources/" + FIXTURE_DIR_NAME
                + "，请从仓库内运行测试");
    }

    /**
     * 夹具缺失或不完整时执行 generate.sh。需要 openssl 与 keytool（JDK 自带）。
     */
    private static void ensureFixtures(File dir) {
        boolean complete = true;
        for (String name : REQUIRED_FILES) {
            if (!new File(dir, name).isFile()) {
                complete = false;
                break;
            }
        }
        if (complete) {
            return;
        }

        File script = new File(dir, "generate.sh");
        if (!script.isFile()) {
            throw new IllegalStateException("TLS 夹具缺失且找不到生成脚本: " + script.getAbsolutePath());
        }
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