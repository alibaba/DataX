package com.alibaba.datax.plugin.reader.ftpreader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import org.apache.commons.net.ftp.FTPClient;
import org.junit.jupiter.api.Test;

import com.alibaba.datax.common.exception.DataXException;

/**
 * retrieveFileStream 在服务端拒绝打开数据连接时返回 null（服务端回 550 就是这种），
 * 而不是抛 IOException。null 一旦交给下游，会在构造 InputStreamReader 时抛 NPE，
 * 报错只剩「出现运行时异常, 请联系我们」。这里锁定「null 必须变成带服务端应答的错误」。
 */
public class StandardFtpHelperTest {

    @Test
    public void nullStreamBecomesReadableError() {
        StandardFtpHelper helper = new StandardFtpHelper();
        helper.ftpClient = new StubFtpClient(null, 550, "550 Failed to open file.\r\n");

        DataXException ex = assertThrows(DataXException.class,
                () -> helper.getInputStream("/upload/area1.txt"));

        assertEquals(FtpReaderErrorCode.OPEN_FILE_ERROR, ex.getErrorCode());
        String message = ex.getMessage();
        assertTrue(message.contains("/upload/area1.txt"), message);
        assertTrue(message.contains("550 Failed to open file."), message);
    }

    @Test
    public void nonNullStreamIsReturnedAsIs() {
        InputStream expected = new ByteArrayInputStream("a,b\n".getBytes(StandardCharsets.UTF_8));
        StandardFtpHelper helper = new StandardFtpHelper();
        helper.ftpClient = new StubFtpClient(expected, 150, "150 Opening data connection.\r\n");

        assertSame(expected, helper.getInputStream("/upload/area1.txt"));
    }

    private static final class StubFtpClient extends FTPClient {
        private final InputStream stream;
        private final int replyCode;
        private final String replyString;

        private StubFtpClient(InputStream stream, int replyCode, String replyString) {
            this.stream = stream;
            this.replyCode = replyCode;
            this.replyString = replyString;
        }

        @Override
        public InputStream retrieveFileStream(String pathname) {
            return stream;
        }

        @Override
        public int getReplyCode() {
            return replyCode;
        }

        @Override
        public String getReplyString() {
            return replyString;
        }
    }
}