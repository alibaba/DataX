package com.alibaba.datax.plugin.writer.ftpwriter.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * jsch 内部日志适配器：按级别转发到插件 slf4j 日志（带 [jsch] 前缀）。
 *
 * <p>jsch 的协商提议等日志多为 INFO 级且每连接数十行，故仅在 DEBUG 级别安装
 * （{@link #installIfDebug()}）：默认级别保持 jsch 静默，排查 Algorithm negotiation fail
 * 与 driverVersion 选择问题时把日志级别调到 DEBUG 即可见 KEX/主机密钥/加密算法协商全过程。
 * isEnabled 映射真实日志级别，避免构建无用调试字符串。
 * mwiede 分支与 jcraft 原版的 Logger 接口一致，各内置版本通用。
 */
public class JSchLogger implements com.jcraft.jsch.Logger {

    private static final Logger LOG = LoggerFactory.getLogger(JSchLogger.class);

    private static final String PREFIX = "[jsch] ";

    /** 仅当日志级别为 DEBUG 时把本适配器安装到 JSch 静态 logger（幂等）。 */
    public static void installIfDebug() {
        if (LOG.isDebugEnabled()) {
            com.jcraft.jsch.JSch.setLogger(new JSchLogger());
        }
    }

    @Override
    public boolean isEnabled(int level) {
        switch (level) {
            case com.jcraft.jsch.Logger.DEBUG:
                return LOG.isDebugEnabled();
            case com.jcraft.jsch.Logger.INFO:
                return LOG.isInfoEnabled();
            case com.jcraft.jsch.Logger.WARN:
                return LOG.isWarnEnabled();
            case com.jcraft.jsch.Logger.ERROR:
            case com.jcraft.jsch.Logger.FATAL:
            default:
                return LOG.isErrorEnabled();
        }
    }

    @Override
    public void log(int level, String message) {
        switch (level) {
            case com.jcraft.jsch.Logger.DEBUG:
                LOG.debug(PREFIX + message);
                break;
            case com.jcraft.jsch.Logger.INFO:
                LOG.info(PREFIX + message);
                break;
            case com.jcraft.jsch.Logger.WARN:
                LOG.warn(PREFIX + message);
                break;
            case com.jcraft.jsch.Logger.ERROR:
            case com.jcraft.jsch.Logger.FATAL:
            default:
                LOG.error(PREFIX + message);
                break;
        }
    }
}