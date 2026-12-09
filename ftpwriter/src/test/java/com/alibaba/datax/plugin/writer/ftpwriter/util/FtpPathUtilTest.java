package com.alibaba.datax.plugin.writer.ftpwriter.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * #961：父目录计算必须把根目录下的文件（"/a.txt"）解析到 "/"，
 * 而不是空串；无目录部分的相对文件名返回 null（调用方跳过 cd）。
 * 普通目录路径的结果与旧实现（substring 到最后一个 '/'）完全一致。
 */
public class FtpPathUtilTest {

    @Test
    @DisplayName("根目录下的文件：父目录是 / 而不是空串")
    public void rootFileParentIsRoot() {
        assertEquals("/", FtpPathUtil.getParentDir("/a.txt"));
        assertEquals("/", FtpPathUtil.getParentDir("/test.txt"));
    }

    @Test
    @DisplayName("普通绝对路径：与旧实现一致，取最后一个 / 之前的部分")
    public void absoluteDirParentUnchanged() {
        assertEquals("/dir", FtpPathUtil.getParentDir("/dir/a.txt"));
        assertEquals("/a/b", FtpPathUtil.getParentDir("/a/b/c.txt"));
        assertEquals("/home/datax/upload",
                FtpPathUtil.getParentDir("/home/datax/upload/datax.txt"));
    }

    @Test
    @DisplayName("无前导斜杠：纯文件名返回 null（不 cd），相对子目录取目录部分")
    public void relativePathWithoutLeadingSlash() {
        assertNull(FtpPathUtil.getParentDir("a.txt"));
        assertNull(FtpPathUtil.getParentDir(""));
        assertEquals("dir", FtpPathUtil.getParentDir("dir/a.txt"));
        assertEquals("dir/sub", FtpPathUtil.getParentDir("dir/sub/a.txt"));
    }

    @Test
    @DisplayName("边界路径：连续斜杠、尾斜杠、仅根目录")
    public void edgePaths() {
        assertEquals("/", FtpPathUtil.getParentDir("//a.txt"));
        assertEquals("/dir", FtpPathUtil.getParentDir("/dir/"));
        assertEquals("/", FtpPathUtil.getParentDir("/"));
    }

    @Test
    @DisplayName("反斜杠不是分隔符：远端文件名里的合法字符不被切开")
    public void backslashIsNotSeparator() {
        assertEquals("/dir", FtpPathUtil.getParentDir("/dir/a\\b.txt"));
        assertNull(FtpPathUtil.getParentDir("a\\b.txt"));
    }
}