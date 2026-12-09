package com.alibaba.datax.plugin.writer.ftpwriter.util;

import org.apache.commons.io.IOUtils;

/**
 * FTP/SFTP 远端路径工具。
 *
 * <p>收敛「取文件父目录」的逻辑：写文件/读文件前需要先 cd 到文件所在目录，
 * 父目录必须是非空路径。根目录下的文件（如 {@code /test.txt}）父目录是 {@code "/"}，
 * 而不是空串——空串会让 ftp 服务端拒绝 CWD（550），
 * 让 jsch 的 {@code cd("")} 直接抛 {@code StringIndexOutOfBoundsException}。</p>
 *
 * <p>只按 {@code '/'} 切分，与 FTP/SFTP 的 UNIX 路径语义保持一致；
 * 不把 {@code '\'} 当分隔符（它在远端文件名里是合法字符）。</p>
 */
final class FtpPathUtil {

    private FtpPathUtil() {
    }

    /**
     * 返回 filePath 的父目录，供写入/读取前切换工作目录使用。
     *
     * <ul>
     *   <li>{@code "/a.txt"} → {@code "/"}</li>
     *   <li>{@code "/dir/a.txt"} → {@code "/dir"}</li>
     *   <li>{@code "dir/a.txt"} → {@code "dir"}</li>
     *   <li>{@code "a.txt"} → {@code null}：没有目录部分，调用方不应 cd，
     *       直接在当前工作目录下操作该文件</li>
     * </ul>
     *
     * @param filePath 远端文件路径（非 null）
     * @return 父目录路径；路径不含目录部分时返回 null
     */
    static String getParentDir(String filePath) {
        int lastSeparator = filePath.lastIndexOf(IOUtils.DIR_SEPARATOR_UNIX);
        if (lastSeparator < 0) {
            return null;
        }
        if (lastSeparator == 0) {
            return String.valueOf(IOUtils.DIR_SEPARATOR_UNIX);
        }
        return filePath.substring(0, lastSeparator);
    }
}