package com.alibaba.datax.plugin.reader.ossreader.util;

import java.net.URL;
import java.net.URLDecoder;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.reader.ossreader.Constant;
import com.alibaba.datax.plugin.reader.ossreader.Key;
import com.alibaba.datax.plugin.reader.ossreader.OssReaderErrorCode;
import com.aliyun.oss.OSSClient;
import com.aliyun.oss.common.comm.SignVersion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * OssUtil 配置解析与签名/URL 参数构造的单元测试。
 * 全部用例只构造客户端并在本地生成预签名 URL，不访问真实 OSS。
 */
class OssUtilTest {

    private static final String ENDPOINT = "http://oss-cn-hangzhou.aliyuncs.com";
    private static final String ACCESS_ID = "test-access-id";
    private static final String ACCESS_KEY = "test-access-key";
    private static final String BUCKET = "test-bucket";
    private static final String OBJECT_KEY = "dir/data.txt";
    private static final String REGION = "cn-hangzhou";

    private static Configuration baseConfig() {
        Map<String, Object> map = new HashMap<String, Object>();
        map.put(Key.ENDPOINT, ENDPOINT);
        map.put(Key.ACCESSID, ACCESS_ID);
        map.put(Key.ACCESSKEY, ACCESS_KEY);
        map.put(Key.BUCKET, BUCKET);
        return Configuration.from(map);
    }

    private static Map<String, String> queryParams(URL url) throws Exception {
        Map<String, String> result = new LinkedHashMap<String, String>();
        String query = url.getQuery();
        if (query == null) {
            return result;
        }
        for (String pair : query.split("&")) {
            int idx = pair.indexOf('=');
            String key = idx < 0 ? pair : pair.substring(0, idx);
            String value = idx < 0 ? "" : pair.substring(idx + 1);
            result.put(URLDecoder.decode(key, "UTF-8"), URLDecoder.decode(value, "UTF-8"));
        }
        return result;
    }

    private static URL presign(OSSClient client, String key) {
        return client.generatePresignedUrl(BUCKET, key,
                new Date(System.currentTimeMillis() + 3600 * 1000L));
    }

    // ---------- 默认行为（向后兼容） ----------

    @Test
    void defaultConfigKeepsV1Signature() throws Exception {
        OSSClient client = OssUtil.initOssClient(baseConfig());
        assertEquals(SignVersion.V1, client.getClientConfiguration().getSignatureVersion());

        Map<String, String> params = queryParams(presign(client, OBJECT_KEY));
        // V1 预签名 URL 的参数形态
        assertEquals(ACCESS_ID, params.get("OSSAccessKeyId"));
        assertTrue(params.get("Expires").matches("\\d+"), "Expires should be epoch seconds");
        assertNotNull(params.get("Signature"));
        assertFalse(params.containsKey("x-oss-signature-version"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"1", "V1", "v1", " 1 "})
    void explicitSignerVersion1KeepsV1(String signerVersion) {
        Configuration conf = baseConfig();
        conf.set(Key.SIGNER_VERSION, signerVersion);
        OSSClient client = OssUtil.initOssClient(conf);
        assertEquals(SignVersion.V1, client.getClientConfiguration().getSignatureVersion());
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"   "})
    void blankSignerVersionFallsBackToV1(String signerVersion) {
        Configuration conf = baseConfig();
        conf.set(Key.SIGNER_VERSION, signerVersion);
        OSSClient client = OssUtil.initOssClient(conf);
        assertEquals(SignVersion.V1, client.getClientConfiguration().getSignatureVersion());
    }

    @Test
    void legacyClientSettingsPreserved() {
        Configuration conf = baseConfig();
        conf.set(Key.CNAME, "oss.example.com");
        OSSClient client = OssUtil.initOssClient(conf);
        assertEquals(Constant.SOCKETTIMEOUT, client.getClientConfiguration().getSocketTimeout());
        assertTrue(client.getClientConfiguration().getCnameExcludeList().contains("oss.example.com"));
    }

    // ---------- V4 签名 ----------

    @Test
    void signerVersion4BuildsV4ClientWithRegion() throws Exception {
        Configuration conf = baseConfig();
        conf.set(Key.SIGNER_VERSION, "4");
        conf.set(Key.REGION_ID, REGION);
        OSSClient client = OssUtil.initOssClient(conf);

        assertEquals(SignVersion.V4, client.getClientConfiguration().getSignatureVersion());
        assertEquals(ENDPOINT, client.getEndpoint().toString());

        URL url = presign(client, OBJECT_KEY);
        // virtual-hosted-style：bucket 拼在 endpoint 主机名前
        assertEquals(BUCKET + ".oss-cn-hangzhou.aliyuncs.com", url.getHost());
        assertEquals("/" + OBJECT_KEY, url.getPath());

        Map<String, String> params = queryParams(url);
        assertEquals("OSS4-HMAC-SHA256", params.get("x-oss-signature-version"));
        String credential = params.get("x-oss-credential");
        assertNotNull(credential, "V4 presigned url must carry x-oss-credential");
        assertTrue(credential.startsWith(ACCESS_ID + "/"), "credential should start with accessId: " + credential);
        assertTrue(credential.endsWith("/" + REGION + "/oss/aliyun_v4_request"),
                "credential scope should contain configured region: " + credential);
        assertTrue(params.get("x-oss-date").matches("\\d{8}T\\d{6}Z"),
                "x-oss-date should be ISO8601 basic format: " + params.get("x-oss-date"));
        assertTrue(params.get("x-oss-expires").matches("\\d+"));
        assertTrue(params.get("x-oss-signature").matches("[0-9a-f]{64}"),
                "V4 signature should be 64 hex chars");
        // V1 的参数不应再出现
        assertFalse(params.containsKey("OSSAccessKeyId"));
        assertFalse(params.containsKey("Signature"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"4", "V4", "v4", " 4 "})
    void signerVersion4AcceptsCaseAndVPrefix(String signerVersion) {
        Configuration conf = baseConfig();
        conf.set(Key.SIGNER_VERSION, signerVersion);
        conf.set(Key.REGION_ID, REGION);
        OSSClient client = OssUtil.initOssClient(conf);
        assertEquals(SignVersion.V4, client.getClientConfiguration().getSignatureVersion());
    }

    @Test
    void numericSignerVersionInJsonIsAccepted() {
        Configuration conf = Configuration.from("{\"endpoint\":\"" + ENDPOINT + "\","
                + "\"accessId\":\"" + ACCESS_ID + "\",\"accessKey\":\"" + ACCESS_KEY + "\","
                + "\"signerVersion\":4,\"regionId\":\"" + REGION + "\"}");
        OSSClient client = OssUtil.initOssClient(conf);
        assertEquals(SignVersion.V4, client.getClientConfiguration().getSignatureVersion());
    }

    @Test
    void regionIdIsTrimmed() throws Exception {
        Configuration conf = baseConfig();
        conf.set(Key.SIGNER_VERSION, "4");
        conf.set(Key.REGION_ID, "  " + REGION + "  ");
        OSSClient client = OssUtil.initOssClient(conf);
        String credential = queryParams(presign(client, OBJECT_KEY)).get("x-oss-credential");
        assertTrue(credential.endsWith("/" + REGION + "/oss/aliyun_v4_request"),
                "regionId should be trimmed before use: " + credential);
    }

    @Test
    void explicitRegionIdWinsOverEndpointRegion() throws Exception {
        Configuration conf = baseConfig();
        conf.set(Key.ENDPOINT, "http://oss-cn-beijing.aliyuncs.com");
        conf.set(Key.SIGNER_VERSION, "4");
        conf.set(Key.REGION_ID, REGION);
        OSSClient client = OssUtil.initOssClient(conf);
        String credential = queryParams(presign(client, OBJECT_KEY)).get("x-oss-credential");
        assertTrue(credential.endsWith("/" + REGION + "/oss/aliyun_v4_request"),
                "explicit regionId must be used as-is: " + credential);
        assertFalse(credential.contains("cn-beijing"));
    }

    @Test
    void signerVersion4WithoutRegionFails() {
        Configuration conf = baseConfig();
        conf.set(Key.SIGNER_VERSION, "4");
        DataXException e = assertThrows(DataXException.class, () -> OssUtil.initOssClient(conf));
        assertEquals(OssReaderErrorCode.CONFIG_INVALID_EXCEPTION, e.getErrorCode());
        assertTrue(e.getMessage().contains("regionId"), e.getMessage());
    }

    @Test
    void signerVersion4WithBlankRegionFails() {
        Configuration conf = baseConfig();
        conf.set(Key.SIGNER_VERSION, "4");
        conf.set(Key.REGION_ID, "   ");
        DataXException e = assertThrows(DataXException.class, () -> OssUtil.initOssClient(conf));
        assertEquals(OssReaderErrorCode.CONFIG_INVALID_EXCEPTION, e.getErrorCode());
        assertTrue(e.getMessage().contains("regionId"), e.getMessage());
    }

    // ---------- V2 签名 ----------

    @Test
    void signerVersion2UsesV2() throws Exception {
        Configuration conf = baseConfig();
        conf.set(Key.SIGNER_VERSION, "2");
        OSSClient client = OssUtil.initOssClient(conf);
        assertEquals(SignVersion.V2, client.getClientConfiguration().getSignatureVersion());
        Map<String, String> params = queryParams(presign(client, OBJECT_KEY));
        assertEquals("OSS2", params.get("x-oss-signature-version"));
    }

    // ---------- 非法配置 ----------

    @ParameterizedTest
    @ValueSource(strings = {"3", "0", "5", "abc", "v3", "4.0"})
    void invalidSignerVersionFails(String signerVersion) {
        Configuration conf = baseConfig();
        conf.set(Key.SIGNER_VERSION, signerVersion);
        DataXException e = assertThrows(DataXException.class, () -> OssUtil.initOssClient(conf));
        assertEquals(OssReaderErrorCode.CONFIG_INVALID_EXCEPTION, e.getErrorCode());
        assertTrue(e.getMessage().contains(signerVersion), e.getMessage());
    }

    @Test
    void invalidEndpointWrappedAsDataXException() {
        Configuration conf = baseConfig();
        conf.set(Key.ENDPOINT, "http://[invalid-endpoint");
        DataXException e = assertThrows(DataXException.class, () -> OssUtil.initOssClient(conf));
        assertEquals(OssReaderErrorCode.ILLEGAL_VALUE, e.getErrorCode());
    }

    // ---------- URL 构造 ----------

    @Test
    void presignedUrlEncodesSpecialCharactersInKey() throws Exception {
        OSSClient client = OssUtil.initOssClient(baseConfig());
        String key = "dir/a b+c.txt";
        URL url = presign(client, key);
        assertEquals(BUCKET + ".oss-cn-hangzhou.aliyuncs.com", url.getHost());
        // 解码后的路径必须与原始 key 一致，且空格不能以字面量出现在 URL 中
        assertEquals("/" + key, url.toURI().getPath());
        assertTrue(url.toString().contains("%20"), url.toString());
    }

    @Test
    void httpsEndpointKeepsScheme() throws Exception {
        Configuration conf = baseConfig();
        conf.set(Key.ENDPOINT, "https://oss-cn-hangzhou.aliyuncs.com");
        conf.set(Key.SIGNER_VERSION, "4");
        conf.set(Key.REGION_ID, REGION);
        OSSClient client = OssUtil.initOssClient(conf);
        URL url = presign(client, OBJECT_KEY);
        assertEquals("https", url.getProtocol());
        assertEquals(BUCKET + ".oss-cn-hangzhou.aliyuncs.com", url.getHost());
    }

    // ---------- parseSignVersion 直接覆盖 ----------

    @Test
    void parseSignVersionNullDefaultsToV1() {
        assertEquals(SignVersion.V1, OssUtil.parseSignVersion(null));
    }

    @ParameterizedTest
    @ValueSource(strings = {"2", "V2", "v2"})
    void parseSignVersion2(String signerVersion) {
        assertEquals(SignVersion.V2, OssUtil.parseSignVersion(signerVersion));
    }

    // ---------- Mockito：可选键缺失/读取行为 ----------

    @Test
    void mockedConfigWithoutOptionalKeysKeepsV1() {
        Configuration conf = mock(Configuration.class);
        when(conf.getString(Key.ENDPOINT)).thenReturn(ENDPOINT);
        when(conf.getString(Key.ACCESSID)).thenReturn(ACCESS_ID);
        when(conf.getString(Key.ACCESSKEY)).thenReturn(ACCESS_KEY);
        // signerVersion / regionId / cname 未打桩，默认返回 null，模拟旧作业配置

        OSSClient client = OssUtil.initOssClient(conf);

        assertEquals(SignVersion.V1, client.getClientConfiguration().getSignatureVersion());
        verify(conf).getString(Key.SIGNER_VERSION);
        verify(conf).getString(Key.REGION_ID);
    }

    @Test
    void mockedConfigV4ReadsRegionId() throws Exception {
        Configuration conf = mock(Configuration.class);
        when(conf.getString(Key.ENDPOINT)).thenReturn(ENDPOINT);
        when(conf.getString(Key.ACCESSID)).thenReturn(ACCESS_ID);
        when(conf.getString(Key.ACCESSKEY)).thenReturn(ACCESS_KEY);
        when(conf.getString(Key.SIGNER_VERSION)).thenReturn("4");
        when(conf.getString(Key.REGION_ID)).thenReturn("cn-shanghai");

        OSSClient client = OssUtil.initOssClient(conf);

        assertEquals(SignVersion.V4, client.getClientConfiguration().getSignatureVersion());
        String credential = queryParams(presign(client, OBJECT_KEY)).get("x-oss-credential");
        assertTrue(credential.endsWith("/cn-shanghai/oss/aliyun_v4_request"), credential);
        verify(conf).getString(Key.REGION_ID);
    }
}