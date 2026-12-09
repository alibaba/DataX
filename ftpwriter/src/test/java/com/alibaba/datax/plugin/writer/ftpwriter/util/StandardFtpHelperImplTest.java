package com.alibaba.datax.plugin.writer.ftpwriter.util;

import org.apache.commons.net.ftp.FTPClient;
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
 * 用 mock 的 FTPClient 锁定「cd 收到的路径」：
 * 根目录文件必须 cd("/")，不能 cd("")（服务端对空路径 CWD 回 550）；
 * 无目录部分的相对文件名不 cd，直接在当前目录操作。
 */
@ExtendWith(MockitoExtension.class)
public class StandardFtpHelperImplTest {

    @Mock
    private FTPClient ftpClient;

    @InjectMocks
    private StandardFtpHelperImpl helper;

    // ------------------------------------------------------ getOutputStream

    @Test
    @DisplayName("写根目录文件 /a.txt：cd 到 / 而不是空串")
    public void writeRootFileCdsToRoot() throws Exception {
        OutputStream expected = new ByteArrayOutputStream();
        when(ftpClient.appendFileStream("/a.txt")).thenReturn(expected);

        assertSame(expected, helper.getOutputStream("/a.txt"));

        verify(ftpClient).changeWorkingDirectory("/");
        verify(ftpClient).appendFileStream("/a.txt");
    }

    @Test
    @DisplayName("写普通目录文件 /dir/a.txt：cd 到 /dir（与旧行为一致）")
    public void writeDirFileCdsToDir() throws Exception {
        OutputStream expected = new ByteArrayOutputStream();
        when(ftpClient.appendFileStream("/dir/a.txt")).thenReturn(expected);

        assertSame(expected, helper.getOutputStream("/dir/a.txt"));

        verify(ftpClient).changeWorkingDirectory("/dir");
    }

    @Test
    @DisplayName("写多级目录文件 /a/b/c.txt：cd 到 /a/b")
    public void writeNestedFileCdsToParent() throws Exception {
        OutputStream expected = new ByteArrayOutputStream();
        when(ftpClient.appendFileStream("/a/b/c.txt")).thenReturn(expected);

        assertSame(expected, helper.getOutputStream("/a/b/c.txt"));

        verify(ftpClient).changeWorkingDirectory("/a/b");
    }

    @Test
    @DisplayName("写无前导斜杠的纯文件名 a.txt：不 cd，直接打开文件")
    public void writeBareRelativeFileSkipsCd() throws Exception {
        OutputStream expected = new ByteArrayOutputStream();
        when(ftpClient.appendFileStream("a.txt")).thenReturn(expected);

        assertSame(expected, helper.getOutputStream("a.txt"));

        verify(ftpClient, never()).changeWorkingDirectory(anyString());
        verify(ftpClient).appendFileStream("a.txt");
    }

    @Test
    @DisplayName("写相对子目录文件 dir/a.txt：cd 到 dir")
    public void writeRelativeDirFileCdsToDir() throws Exception {
        OutputStream expected = new ByteArrayOutputStream();
        when(ftpClient.appendFileStream("dir/a.txt")).thenReturn(expected);

        assertSame(expected, helper.getOutputStream("dir/a.txt"));

        verify(ftpClient).changeWorkingDirectory("dir");
    }

    // -------------------------------------------------- getRemoteFileContent

    @Test
    @DisplayName("读根目录文件 /a.txt：cd 到 / 而不是空串")
    public void readRootFileCdsToRoot() throws Exception {
        when(ftpClient.completePendingCommand()).thenReturn(true);

        assertEquals("", helper.getRemoteFileContent("/a.txt"));

        verify(ftpClient).changeWorkingDirectory("/");
        verify(ftpClient).retrieveFile(eq("/a.txt"), any(ByteArrayOutputStream.class));
    }

    @Test
    @DisplayName("读普通目录文件 /dir/a.txt：cd 到 /dir（与旧行为一致）")
    public void readDirFileCdsToDir() throws Exception {
        when(ftpClient.completePendingCommand()).thenReturn(true);

        assertEquals("", helper.getRemoteFileContent("/dir/a.txt"));

        verify(ftpClient).changeWorkingDirectory("/dir");
    }

    @Test
    @DisplayName("读无前导斜杠的纯文件名 a.txt：不 cd")
    public void readBareRelativeFileSkipsCd() throws Exception {
        when(ftpClient.completePendingCommand()).thenReturn(true);

        assertEquals("", helper.getRemoteFileContent("a.txt"));

        verify(ftpClient, never()).changeWorkingDirectory(anyString());
        verify(ftpClient).retrieveFile(eq("a.txt"), any(ByteArrayOutputStream.class));
    }
}