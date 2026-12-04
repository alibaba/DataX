package com.alibaba.datax.common.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.Charset;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * DESCipher 用于作业配置中密码的加解密（与旧版 delphi 客户端互通），
 * 这里保证"加密 -> 十六进制字符串 -> 解密"链路正确。
 */
public class DESCipherTest {

    private static final byte[] KEY = "12345678".getBytes(Charset.forName("UTF-8"));
    private static final String KEY_STRING = "12345678";

    @Test
    @DisplayName("字节加解密可还原原文")
    public void testEncryptDecryptBytes() throws Exception {
        byte[] plain = "datax-secret".getBytes(Charset.forName("UTF-8"));
        byte[] encrypted = DESCipher.encrypt(plain, KEY);
        assertTrue(encrypted.length > 0);
        assertArrayEquals(plain, DESCipher.decrypt(encrypted, KEY));
    }

    @Test
    @DisplayName("字符串形式使用十六进制密文，可还原明文")
    public void testEncryptDecryptString() {
        String plain = "datax-password-中文";
        String encrypted = DESCipher.encrypt(plain, KEY_STRING);
        assertNotNull(encrypted);
        assertEquals(plain, DESCipher.decrypt(encrypted, KEY_STRING));
    }

    @Test
    @DisplayName("相同明文两次加密结果一致（DES + 随机源不参与结果）")
    public void testEncryptIsStable() {
        assertEquals(DESCipher.encrypt("same", KEY_STRING), DESCipher.encrypt("same", KEY_STRING));
    }

    @Test
    @DisplayName("十六进制与字节互转")
    public void testHexRoundTrip() {
        byte[] raw = new byte[]{0x00, 0x0f, (byte) 0xa0, (byte) 0xff};
        String hex = DESCipher.byte2hex(raw);
        assertEquals("000FA0FF", hex);
        assertArrayEquals(raw, DESCipher.hex2byte(hex.getBytes(Charset.forName("UTF-8"))));
    }

    @Test
    @DisplayName("奇数长度十六进制串直接报错")
    public void testHex2ByteWithOddLength() {
        assertThrows(IllegalArgumentException.class,
                () -> DESCipher.hex2byte("ABC".getBytes(Charset.forName("UTF-8"))));
    }

    @Test
    @DisplayName("默认 KEY 为空串时不抛异常，返回 null 由调用方兜底")
    public void testDefaultKeyIsEmpty() {
        assertEquals("", DESCipher.KEY);
        assertNull(DESCipher.encrypt("datax"));
        assertNull(DESCipher.decrypt("00"));
    }
}