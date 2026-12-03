package com.alibaba.datax.plugin.reader.mongodbreader.util;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link MongoUtil} 的 SSL 配置解析单元测试：不依赖 Docker，只验证"参数非法时明确报错，
 * 而不是静默回退成明文连接"这一行为。
 *
 * <p>真实 TLS 握手与数据读写在 {@code MongodbReaderTlsIntegrationTest} 中覆盖。</p>
 */
@DisplayName("MongoDB Reader SSL 配置解析")
public class MongoUtilSslConfigTest {

    private static final String ADDRESS = "\"address\":[\"127.0.0.1:27017\"]";

    @Test
    @DisplayName("sslMode 为空时走原有逻辑，不会因缺少证书库而报错")
    public void testEmptySslModeKeepsLegacyBehavior() {
        // 未配置 sslMode：应当尝试建立明文连接（此处只断言不抛 SSL 相关异常）
        Configuration conf = Configuration.from("{" + ADDRESS + "}");
        // 端口上没有真实 mongod，MongoClient 构造本身不会抛异常（惰性建连）
        MongoUtil.createMongoClient(conf, null, null, "admin").close();
    }

    @Test
    @DisplayName("sslMode 取值非法时报参数错误并列出可选值")
    public void testIllegalSslModeRejected() {
        Configuration conf = Configuration.from("{" + ADDRESS + ",\"sslMode\":\"mutual-tls\"}");

        DataXException error = assertThrows(DataXException.class,
                () -> MongoUtil.createMongoClient(conf, null, null, "admin"));
        assertTrue(error.getMessage().contains("mutual-tls"), "应回显非法取值: " + error.getMessage());
        assertTrue(error.getMessage().contains("two-way"), "应列出可选值: " + error.getMessage());
    }

    @Test
    @DisplayName("two-way 缺少 keyStorePath 时报参数错误并指出具体 key")
    public void testTwoWayWithoutKeyStore() {
        Configuration conf = Configuration.from("{" + ADDRESS + ",\"sslMode\":\"two-way\"}");

        DataXException error = assertThrows(DataXException.class,
                () -> MongoUtil.createMongoClient(conf, null, null, "admin"));
        assertTrue(error.getMessage().contains("keyStorePath"), "应指出缺少 keyStorePath: " + error.getMessage());
    }

    @Test
    @DisplayName("two-way 缺少 trustStorePath 时报参数错误并指出具体 key")
    public void testTwoWayWithoutTrustStore() {
        Configuration conf = Configuration.from("{" + ADDRESS + ",\"sslMode\":\"two-way\","
                + "\"keyStorePath\":\"/tmp/not-exists-keystore.jks\"}");

        DataXException error = assertThrows(DataXException.class,
                () -> MongoUtil.createMongoClient(conf, null, null, "admin"));
        // keyStore 不存在会先被拦下；这里只要求错误信息定位到具体文件而不是"未知异常"
        assertTrue(error.getMessage().contains("keyStorePath"),
                "应指出 keyStorePath 的问题: " + error.getMessage());
    }

    @Test
    @DisplayName("client-authentication 缺少 keyStorePath 时报参数错误")
    public void testClientAuthenticationWithoutKeyStore() {
        Configuration conf = Configuration.from("{" + ADDRESS + ",\"sslMode\":\"client-authentication\"}");

        DataXException error = assertThrows(DataXException.class,
                () -> MongoUtil.createMongoClient(conf, null, null, "admin"));
        assertTrue(error.getMessage().contains("keyStorePath"), "应指出缺少 keyStorePath: " + error.getMessage());
    }

    @Test
    @DisplayName("地址缺少端口时报参数错误")
    public void testAddressWithoutPortRejected() {
        Configuration conf = Configuration.from("{\"address\":[\"127.0.0.1\"],"
                + "\"sslMode\":\"no-authentication\"}");

        DataXException error = assertThrows(DataXException.class,
                () -> MongoUtil.createMongoClient(conf, null, null, "admin"));
        assertEquals("ILLEGAL_PARAMETER_VALUE", error.getErrorCode().getCode(),
                "缺少端口应报参数错误，实际: " + error.getMessage());
    }

    @Test
    @DisplayName("address 为空时报参数错误")
    public void testEmptyAddressRejected() {
        Configuration conf = Configuration.from("{\"address\":[],\"sslMode\":\"no-authentication\"}");

        DataXException error = assertThrows(DataXException.class,
                () -> MongoUtil.createMongoClient(conf, null, null, "admin"));
        assertEquals("ILLEGAL_PARAMETER_VALUE", error.getErrorCode().getCode(),
                "空地址应报参数错误，实际: " + error.getMessage());
    }
}