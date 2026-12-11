package com.alibaba.datax.plugin.writer.ftpwriter.util;

import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.Session;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * #961：getOutputStream / getRemoteFileContent 在打开文件前 cd 到父目录。
 * 用 mock 的 ChannelSftp 锁定「cd 收到的路径」：
 * 根目录文件必须 cd("/")，不能 cd("")——jsch 对空串路径直接抛
 * StringIndexOutOfBoundsException（remoteAbsolutePath 里 charAt(0)）；
 * 无目录部分的相对文件名不 cd，直接在当前目录操作。
 */
@ExtendWith(MockitoExtension.class)
public class SftpHelperImplTest {

    @Mock
    private Session session;

    @Mock
    private ChannelSftp channelSftp;

    @InjectMocks
    private SftpHelperImpl helper;

    // ------------------------------------------------------ getOutputStream

    @Test
    @DisplayName("写根目录文件 /a.txt：cd 到 / 而不是空串")
    public void writeRootFileCdsToRoot() throws Exception {
        OutputStream expected = new ByteArrayOutputStream();
        when(channelSftp.put("/a.txt", ChannelSftp.APPEND)).thenReturn(expected);

        assertSame(expected, helper.getOutputStream("/a.txt"));

        verify(channelSftp).cd("/");
        verify(channelSftp).put("/a.txt", ChannelSftp.APPEND);
    }

    @Test
    @DisplayName("写普通目录文件 /dir/a.txt：cd 到 /dir（与旧行为一致）")
    public void writeDirFileCdsToDir() throws Exception {
        OutputStream expected = new ByteArrayOutputStream();
        when(channelSftp.put("/dir/a.txt", ChannelSftp.APPEND)).thenReturn(expected);

        assertSame(expected, helper.getOutputStream("/dir/a.txt"));

        verify(channelSftp).cd("/dir");
    }

    @Test
    @DisplayName("写多级目录文件 /a/b/c.txt：cd 到 /a/b")
    public void writeNestedFileCdsToParent() throws Exception {
        OutputStream expected = new ByteArrayOutputStream();
        when(channelSftp.put("/a/b/c.txt", ChannelSftp.APPEND)).thenReturn(expected);

        assertSame(expected, helper.getOutputStream("/a/b/c.txt"));

        verify(channelSftp).cd("/a/b");
    }

    @Test
    @DisplayName("写无前导斜杠的纯文件名 a.txt：不 cd，直接打开文件")
    public void writeBareRelativeFileSkipsCd() throws Exception {
        OutputStream expected = new ByteArrayOutputStream();
        when(channelSftp.put("a.txt", ChannelSftp.APPEND)).thenReturn(expected);

        assertSame(expected, helper.getOutputStream("a.txt"));

        verify(channelSftp, never()).cd(anyString());
        verify(channelSftp).put("a.txt", ChannelSftp.APPEND);
    }

    @Test
    @DisplayName("写相对子目录文件 dir/a.txt：cd 到 dir")
    public void writeRelativeDirFileCdsToDir() throws Exception {
        OutputStream expected = new ByteArrayOutputStream();
        when(channelSftp.put("dir/a.txt", ChannelSftp.APPEND)).thenReturn(expected);

        assertSame(expected, helper.getOutputStream("dir/a.txt"));

        verify(channelSftp).cd("dir");
    }

    // -------------------------------------------------- getRemoteFileContent

    @Test
    @DisplayName("读根目录文件 /a.txt：cd 到 / 而不是空串")
    public void readRootFileCdsToRoot() throws Exception {
        assertEquals("", helper.getRemoteFileContent("/a.txt"));

        verify(channelSftp).cd("/");
        verify(channelSftp).get(eq("/a.txt"), any(ByteArrayOutputStream.class));
    }

    @Test
    @DisplayName("读普通目录文件 /dir/a.txt：cd 到 /dir（与旧行为一致）")
    public void readDirFileCdsToDir() throws Exception {
        assertEquals("", helper.getRemoteFileContent("/dir/a.txt"));

        verify(channelSftp).cd("/dir");
    }

    @Test
    @DisplayName("读无前导斜杠的纯文件名 a.txt：不 cd")
    public void readBareRelativeFileSkipsCd() throws Exception {
        assertEquals("", helper.getRemoteFileContent("a.txt"));

        verify(channelSftp, never()).cd(anyString());
        verify(channelSftp).get(eq("a.txt"), any(ByteArrayOutputStream.class));
    }
}