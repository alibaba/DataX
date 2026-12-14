package com.alibaba.datax.plugin.writer.gaussdbwriter;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.opengauss.ssl.BouncyCastlePrivateKeyFactory;

import java.security.MessageDigest;
import java.security.Provider;
import java.security.Security;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * 内置 BouncyCastle 回归：openGauss 驱动在 SM3 认证/加密私钥路径上通过
 * {@link BouncyCastlePrivateKeyFactory#initBouncyCastleProvider()} 反射加载 BC provider，
 * 插件 libs 内置 bcprov 后该路径必须开箱可用（无需用户手工放 bcprov jar）。
 */
public class GaussDbBouncyCastleTest {

    @Test
    @DisplayName("驱动可通过内置 BouncyCastle 加载 BC provider 并计算 SM3")
    public void loadsBouncyCastleProviderForSm3() throws Exception {
        Security.removeProvider("BC");
        Provider provider = BouncyCastlePrivateKeyFactory.initBouncyCastleProvider();
        assertNotNull(provider, "应从插件内置 bcprov 加载到 BouncyCastleProvider");
        Security.addProvider(provider);

        MessageDigest digest = MessageDigest.getInstance("SM3", "BC");
        byte[] hash = digest.digest("abc".getBytes("UTF-8"));
        StringBuilder hex = new StringBuilder();
        for (byte b : hash) {
            hex.append(String.format("%02x", b));
        }
        // SM3("abc") 标准测试向量
        assertEquals("66c7f0f462eeedd9d1f2d46bdc10e4e24167c4875cf2f7a2297da02b8f4ba8e0",
                hex.toString());
    }
}
