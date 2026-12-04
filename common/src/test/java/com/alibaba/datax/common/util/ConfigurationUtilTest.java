package com.alibaba.datax.common.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ConfigurationUtil.filterSensitive 用于把上报 metrics 中的密码类字段替换为 ***，
 * 避免把作业密钥带到日志/服务端。
 */
public class ConfigurationUtilTest {

    @Test
    @DisplayName("null 输入原样返回")
    public void testNullOrigin() {
        assertNull(ConfigurationUtil.filterSensitive(null));
    }

    @Test
    @DisplayName("密码类字段被替换为等长星号，普通字段保持原样")
    public void testFilterSensitiveKeys() {
        Configuration origin = Configuration.from("{\n" +
                "  \"username\": \"datax\",\n" +
                "  \"password\": \"secret\",\n" +
                "  \"inner\": {\"accessKeyId\": \"AK\", \"accessKeySecret\": \"SK\"},\n" +
                "  \"list\": [{\"clientPassword\": \"pwd\"}]\n" +
                "}");
        Configuration filtered = ConfigurationUtil.filterSensitive(origin);

        assertEquals("datax", filtered.getString("username"));
        assertEquals("******", filtered.getString("password"));
        assertEquals("**", filtered.getString("inner.accessKeyId"));
        assertEquals("**", filtered.getString("inner.accessKeySecret"));
        assertEquals("***", filtered.getString("list[0].clientPassword"));
    }

    @Test
    @DisplayName("不修改入参 Configuration")
    public void testOriginNotModified() {
        Configuration origin = Configuration.from("{\"password\": \"secret\"}");
        Configuration filtered = ConfigurationUtil.filterSensitive(origin);

        assertEquals("******", filtered.getString("password"));
        assertEquals("secret", origin.getString("password"));
    }

    @Test
    @DisplayName("大小写不敏感的敏感 key 匹配")
    public void testCaseInsensitiveMatch() {
        Configuration filtered = ConfigurationUtil.filterSensitive(
                Configuration.from("{\"PassWord\": \"abc\"}"));
        assertEquals("***", filtered.getString("PassWord"));
    }

    @Test
    @DisplayName("非字符串的敏感 key 不做替换")
    public void testNonStringSensitiveValue() {
        Configuration filtered = ConfigurationUtil.filterSensitive(
                Configuration.from("{\"password\": 123456}"));
        assertEquals(Integer.valueOf(123456), filtered.getInt("password"));
        assertNotNull(filtered.get("password"));
        assertTrue(filtered.getKeys().contains("password"));
    }
}