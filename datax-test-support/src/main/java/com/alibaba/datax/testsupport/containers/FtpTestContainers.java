package com.alibaba.datax.testsupport.containers;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * FTP / SFTP 集成测试的容器定义与「客户端兼容性」差异说明。
 *
 * <p>这个类集中收敛了两处**必须**做、否则 DataX 连不上容器**的非显然配置**。
 * 它们都是镜像侧的限制，不是 DataX 的缺陷，所以修在测试夹具里而不是改插件代码。</p>
 *
 * <h3>1. SFTP：必须给 sshd 追加 legacy 算法（compat 夹具）</h3>
 *
 * <p>DataX ftp 插件的 jsch 已版本可配：默认 {@code com.github.mwiede} 维护分支，
 * 作业 {@code driverVersion} 可配 com.jcraft 原版回退老 SSH 服务器。
 * 原版 jsch 只会协商 {@code diffie-hellman-group14-sha1} / {@code diffie-hellman-group1-sha1}
 * 这类 KEX，以及 {@code ssh-rsa}（SHA-1）主机密钥。
 * 而 {@code atmoz/sftp:alpine} 自带的 OpenSSH 10.x 默认只剩
 * {@code mlkem768x25519-sha256} / {@code curve25519-sha256} 等新算法，
 * 原版 jsch 直接连接会抛 {@code JSchException: Algorithm negotiation fail}。</p>
 *
 * <p>因此 {@link #sftp()} 把整份 {@code /etc/ssh/sshd_config} 替换掉（该镜像的 sshd_config 没有
 * {@code Include} 指令，放 {@code sshd_config.d/} 下的配置不会生效），
 * 在保留原有 {@code ChrootDirectory %h} 等行为的同时补上 legacy 算法，
 * 使全部内置 jsch 版本都能连接，便于同一夹具验证版本选择。
 * {@link #sftpModernOnly()} 是反向夹具：只开新算法，用于 #1868 回归验证
 * （默认新版可连、原版 jsch 必然协商失败）。</p>
 *
 * <h3>2. FTP：PASV 端口段必须与容器内一致</h3>
 *
 * <p>{@code delfer/alpine-ftp-server} 的 entrypoint 用
 * {@code vsftpd -opasv_min_port=$MIN_PORT -opasv_max_port=$MAX_PORT} 启动，
 * 默认 {@code 21000-21010}。DataX 的 {@code StandardFtpHelperImpl} 固定调用
 * {@code enterLocalPassiveMode()}，所以必须把这一段 1:1 映射出来，
 * 否则数据通道会 {@code Connection refused}（登录成功、传输失败，很容易误判）。</p>
 *
 * <p>另外 vsftpd 默认 {@code port_enable} 关闭、只接受 PASV，因此
 * {@code connectPattern=PORT} 在本夹具下无法验证，相关用例已显式跳过并说明原因。</p>
 */
public final class FtpTestContainers {

    /** 共享的固定账号，两个协议复用，便于用例断言。 */
    public static final String USERNAME = "datax";
    public static final String PASSWORD = "datax123456";

    /** 容器内用户根目录。SFTP 下被 ChrootDirectory 约束到这里。 */
    public static final String ROOT = "/home/" + USERNAME;

    /** PASV 端口段大小，整段都要映射。 */
    private static final int PASV_PORT_COUNT = 11;

    /*
     * 镜像钉 digest：两个上游都只发浮动 tag（delfer 只有 latest，atmoz 只有 alpine），
     * 而镜像内容漂移会直接破坏算法协商：OpenSSH 10.x 只剩新算法时，
     * 原版 jsch 直接协商失败（见类注释）。钉 digest 后 CI 不会在未来某天随机变红。
     * 升级方式：docker pull 验证新镜像后更新 digest，并重跑 ftpreader/ftpwriter 全部
     * 集成测试（重点：全部内置 jsch 版本的算法协商、PASV 端口段）。
     * tag 仅作可读注释保留，digest 优先生效。
     */
    private static final String FTP_IMAGE =
            "delfer/alpine-ftp-server:latest@sha256:b27013e7436cea343826ba7edb77aa3a8b2d22df14e366b82d10a3b0b5ecc880";
    private static final String SFTP_IMAGE =
            "atmoz/sftp:alpine@sha256:20b882ac9063f3e27f7598cabb5e06d1451ca6b9ca89de0a33e845d4686c2023";

    private FtpTestContainers() {
    }

    /**
     * 起一个 vsftpd，PASV 端口段已映射。
     */
    public static GenericContainer<?> ftp() {
        // PASV 端口段必须在「宿主端口 == 容器端口」的前提下映射：
        // PASV 应答里回的是容器内端口，客户端会直接连宿主的同一个端口。
        // 因此这段端口不能写死（ftpreader / ftpwriter 两个模块会并行跑，
        // CI 的 -T 1C 也会并行构建），必须在运行时挑一段空闲端口。
        int pasvBasePort = findFreePortBlock(PASV_PORT_COUNT);

        int[] pasvPorts = new int[PASV_PORT_COUNT];
        for (int i = 0; i < pasvPorts.length; i++) {
            pasvPorts[i] = pasvBasePort + i;
        }

        GenericContainer<?> container = new GenericContainer<>(DockerImageName.parse(FTP_IMAGE))
                .withExposedPorts(21)
                // ADDRESS 让 vsftpd 在 PASV 应答里回 127.0.0.1，
                // 与 Testcontainers 提供的宿主侧映射地址一致。
                .withEnv("USERS", USERNAME + "|" + PASSWORD + "|" + ROOT)
                .withEnv("ADDRESS", "127.0.0.1")
                .withEnv("MIN_PORT", String.valueOf(pasvBasePort))
                .withEnv("MAX_PORT", String.valueOf(pasvBasePort + PASV_PORT_COUNT - 1));

        container.addExposedPorts(pasvPorts);
        List<String> bindings = new ArrayList<String>();
        for (int port : pasvPorts) {
            bindings.add(port + ":" + port);
        }
        container.setPortBindings(bindings);

        // 只能等 21：PASV 端口段仅在数据传输时临时监听，
        // 用默认的 Wait.forListeningPort()（检查全部暴露端口）会永远超时。
        return container.waitingFor(Wait.forListeningPorts(21));
    }

    /**
     * 找一段在宿主上空闲的连续端口。
     *
     * <p>verify 阶段关闭探测 socket，容器启动阶段才占用端口，因此仍存在理论上的
     * 竞争窗口；但由于每次挑的都是「当前空闲」的段，加上 Job 级并发度有限，
     * 实测在 -T 1C 全量构建下稳定。</p>
     */
    private static int findFreePortBlock(int count) {
        for (int attempt = 0; attempt < 50; attempt++) {
            int base = 21000 + (int) (Math.random() * 2000);
            List<java.net.ServerSocket> sockets = new ArrayList<java.net.ServerSocket>();
            boolean ok = true;
            for (int i = 0; i < count; i++) {
                try {
                    sockets.add(new java.net.ServerSocket(base + i));
                } catch (IOException e) {
                    ok = false;
                    break;
                }
            }
            for (java.net.ServerSocket socket : sockets) {
                try {
                    socket.close();
                } catch (IOException ignored) {
                    // 关闭失败不影响结果
                }
            }
            if (ok) {
                return base;
            }
        }
        throw new IllegalStateException("找不到可用的连续端口段: count=" + count);
    }

    /**
     * 起一个 sshd（atmoz/sftp），sshd_config 已替换为全部内置 jsch 版本都能协商的算法集合。
     */
    public static GenericContainer<?> sftp() throws IOException {
        return sftpWithConfig(writeSshdCompatConfig(true));
    }

    /**
     * 起一个**不做 chroot** 的 sshd（atmoz/sftp），算法集合同 {@link #sftp()}。
     *
     * <p>用于根目录写入的端到端回归（#961）：{@link #sftp()} 的 {@code ChrootDirectory %h}
     * 受 OpenSSH 安全约束，chroot 根目录必须 root 属主且不可被登录用户写，
     * 因此客户端视角的「/」永远写不进文件，无法验证「写 /test.txt 落在根目录」。
     * 本夹具去掉 chroot，客户端的「/」就是容器真实根目录，
     * 用例侧把根目录临时置为可写（一次性测试容器）后即可端到端验证。</p>
     */
    public static GenericContainer<?> sftpNoChroot() throws IOException {
        return sftpWithConfig(writeSshdCompatConfig(false));
    }

    private static GenericContainer<?> sftpWithConfig(Path sshdConfig) {
        // SFTP_USERS 格式：user:pass:uid:gid:subdir，最后一个字段会建成 /home/<user>/<subdir>
        String usersConf = USERNAME + ":" + PASSWORD + ":1001:1001:upload";

        return new GenericContainer<>(DockerImageName.parse(SFTP_IMAGE))
                .withExposedPorts(22)
                .withCopyFileToContainer(MountableFile.forHostPath(sshdConfig), "/etc/ssh/sshd_config")
                .withEnv("SFTP_USERS", usersConf)
                .waitingFor(Wait.forListeningPorts(22));
    }

    /**
     * 生成兼容全部内置 jsch 版本（含 com.jcraft 原版）的 sshd_config。
     *
     * <p>内容与镜像原生 sshd_config 保持一致，仅追加 legacy KEX / 主机密钥 / 加密算法。</p>
     *
     * @param chroot 是否保留镜像原生的 {@code ChrootDirectory %h}
     */
    static Path writeSshdCompatConfig(boolean chroot) throws IOException {
        String config = ""
                + "Port 22\n"
                + "Protocol 2\n"
                + "HostKey /etc/ssh/ssh_host_ed25519_key\n"
                + "HostKey /etc/ssh/ssh_host_rsa_key\n"
                + "UseDNS no\n"
                + "PermitRootLogin no\n"
                + "X11Forwarding no\n"
                + "AllowTcpForwarding no\n"
                + "Subsystem sftp internal-sftp\n"
                + "ForceCommand internal-sftp\n"
                + (chroot ? "ChrootDirectory %h\n" : "")
                // 以下几行是为原版 jsch 保留的 legacy 算法
                + "KexAlgorithms +diffie-hellman-group14-sha1,diffie-hellman-group1-sha1\n"
                + "HostKeyAlgorithms +ssh-rsa\n"
                + "PubkeyAcceptedAlgorithms +ssh-rsa\n"
                + "Ciphers +aes128-cbc,aes256-cbc,3des-cbc\n"
                + "MACs +hmac-sha1\n";

        Path configFile = Files.createTempFile("datax-sshd-config", ".conf");
        Files.write(configFile, config.getBytes(StandardCharsets.UTF_8));
        configFile.toFile().deleteOnExit();
        return configFile;
    }

    /**
     * 起一个只开新算法的 sshd（atmoz/sftp）：#1868 回归夹具。
     *
     * <p>主机密钥仅 ed25519/rsa-sha2（无 ssh-rsa/SHA-1、无 ecdsa），KEX 仅 curve25519，
     * 加密仅 chacha20/AES-GCM：原版 jsch 必然 {@code Algorithm negotiation fail}，
     * 默认 mwiede 分支可正常连接。</p>
     *
     * <p>KEX 只留 curve25519 是有意为之：Java 8 下它依赖 BouncyCastle，
     * 发布包已随默认版本目录内置 bcprov——默认版本能连上即证明
     * 版本目录递归加载与 BC 生效。</p>
     */
    public static GenericContainer<?> sftpModernOnly() throws IOException {
        Path sshdConfig = writeModernOnlyConfig();
        String usersConf = USERNAME + ":" + PASSWORD + ":1001:1001:upload";

        return new GenericContainer<>(DockerImageName.parse(SFTP_IMAGE))
                .withExposedPorts(22)
                .withCopyFileToContainer(MountableFile.forHostPath(sshdConfig), "/etc/ssh/sshd_config")
                .withEnv("SFTP_USERS", usersConf)
                .waitingFor(Wait.forListeningPorts(22));
    }

    /** 生成仅新算法的 sshd_config（无 legacy，原版 jsch 无法协商）。 */
    static Path writeModernOnlyConfig() throws IOException {
        String config = ""
                + "Port 22\n"
                + "HostKey /etc/ssh/ssh_host_ed25519_key\n"
                + "HostKey /etc/ssh/ssh_host_rsa_key\n"
                + "UseDNS no\n"
                + "PermitRootLogin no\n"
                + "X11Forwarding no\n"
                + "AllowTcpForwarding no\n"
                + "Subsystem sftp internal-sftp\n"
                + "ForceCommand internal-sftp\n"
                + "ChrootDirectory %h\n"
                + "KexAlgorithms curve25519-sha256,curve25519-sha256@libssh.org\n"
                + "HostKeyAlgorithms ssh-ed25519,rsa-sha2-512,rsa-sha2-256\n"
                + "PubkeyAcceptedAlgorithms ssh-ed25519,rsa-sha2-512,rsa-sha2-256\n"
                + "Ciphers chacha20-poly1305@openssh.com,aes256-gcm@openssh.com,aes128-gcm@openssh.com\n"
                + "MACs hmac-sha2-256-etm@openssh.com,hmac-sha2-512-etm@openssh.com\n";

        Path configFile = Files.createTempFile("datax-sshd-modern-config", ".conf");
        Files.write(configFile, config.getBytes(StandardCharsets.UTF_8));
        configFile.toFile().deleteOnExit();
        return configFile;
    }

    /**
     * 读取容器内文件的辅助方法，便于用例断言「服务器上到底落了什么」。
     */
    public static String readFile(GenericContainer<?> container, String path) throws Exception {
        return container.execInContainer("cat", path).getStdout();
    }
}