package com.alibaba.datax.plugin.reader.mongodbreader.util;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientURI;
import com.mongodb.ReadPreference;
import com.mongodb.TaggableReadPreference;
import com.mongodb.Tag;
import com.mongodb.TagSet;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link MongoUtil} 的 uri/option 连接串构造与解析单元测试：不连接真实 MongoDB，
 * 只验证连接串拼接、参数覆盖与驱动解析结果（readPreferenceTags/authSource/replicaSet 等）。
 *
 * <p>背景：issue #2241，旧实现只解析 address/userName/password/database，
 * readPreference=secondaryPreferred&amp;readPreferenceTags=... 这类连接参数无法配置。</p>
 */
@DisplayName("MongoDB Reader uri/option 连接串构造与解析")
public class MongoUtilUriOptionTest {

    private static final String ADDRESS = "\"address\":[\"127.0.0.1:27017\"]";

    private static Configuration conf(String json) {
        return Configuration.from(json);
    }

    // ---------- 旧字段拼接 ----------

    @Test
    @DisplayName("旧字段拼接：address/userName/password/鉴权库 组成连接串")
    public void testLegacyFieldsBuildUri() {
        Configuration conf = conf("{\"address\":[\"h1:27017\",\"h2:27018\"]}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, "user", "pass", "admin");

        assertEquals("mongodb://user:pass@h1:27017,h2:27018/admin", uri.getURI());
        assertEquals(Arrays.asList("h1:27017", "h2:27018"), uri.getHosts());
        assertEquals("admin", uri.getDatabase());
        assertEquals("user", uri.getCredentials().getUserName());
        assertEquals("admin", uri.getCredentials().getSource());
    }

    @Test
    @DisplayName("匿名连接：未配置用户名密码时连接串不带 userinfo")
    public void testAnonymousUriHasNoUserInfo() {
        Configuration conf = conf("{" + ADDRESS + "}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, null, null, "admin");

        assertEquals("mongodb://127.0.0.1:27017/admin", uri.getURI());
        assertNull(uri.getCredentials());
    }

    @Test
    @DisplayName("用户名/密码中的特殊字符被 URL 编码，驱动解析后还原")
    public void testSpecialCharsEncodedAndRoundTrip() {
        Configuration conf = conf("{" + ADDRESS + "}");
        String userName = "u@ser:1";
        String password = "p@ss:w/rd+%";

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, userName, password, "admin");

        assertTrue(uri.getURI().contains("u%40ser%3A1:p%40ss%3Aw%2Frd%2B%25@"),
                "userinfo 应被编码: " + uri.getURI());
        assertEquals(userName, uri.getUsername());
        assertEquals(password, new String(uri.getPassword()));
    }

    // ---------- 显式 uri 优先 ----------

    @Test
    @DisplayName("显式 uri 优先于旧字段拼接")
    public void testExplicitUriWinsOverLegacyFields() {
        Configuration conf = conf("{" + ADDRESS + ","
                + "\"uri\":\"mongodb://uriuser:pwd@urihost:27019/uridb?replicaSet=rs9\"}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, "legacyuser", "legacypass", "legacydb");

        assertEquals(Collections.singletonList("urihost:27019"), uri.getHosts());
        assertEquals("uridb", uri.getDatabase());
        assertEquals("uriuser", uri.getCredentials().getUserName());
        assertEquals("rs9", uri.getOptions().getRequiredReplicaSetName());
    }

    @Test
    @DisplayName("显式 uri 无路径段时，合并 option 自动补 '/'")
    public void testUriWithoutPathGetsSlashBeforeQuery() {
        Configuration conf = conf("{\"uri\":\"mongodb://127.0.0.1:27017\","
                + "\"option\":{\"replicaSet\":\"rs0\"}}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, null, null, null);

        assertEquals("mongodb://127.0.0.1:27017/?replicaSet=rs0", uri.getURI());
        assertEquals("rs0", uri.getOptions().getRequiredReplicaSetName());
    }

    // ---------- option 合并与覆盖 ----------

    @Test
    @DisplayName("issue #2241 场景：option 配置 readPreference 与 readPreferenceTags 生效")
    public void testReadPreferenceTagsFromOption() {
        Configuration conf = conf("{" + ADDRESS + ",\"option\":{"
                + "\"readPreference\":\"secondaryPreferred\","
                + "\"readPreferenceTags\":\"role-cmgo:readonly-group\"}}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, "user", "pass", "admin");

        ReadPreference rp = uri.getOptions().getReadPreference();
        assertEquals("secondaryPreferred", rp.getName());
        assertTrue(rp instanceof TaggableReadPreference, "应解析为可带标签的读偏好");
        assertEquals(Collections.singletonList(new TagSet(new Tag("role-cmgo", "readonly-group"))),
                ((TaggableReadPreference) rp).getTagSetList());
    }

    @Test
    @DisplayName("option 覆盖显式 uri 中的同名参数")
    public void testOptionOverridesUriParam() {
        Configuration conf = conf("{\"uri\":\"mongodb://127.0.0.1:27017/?readPreference=secondary&connectTimeoutMS=1000\","
                + "\"option\":{\"readPreference\":\"secondaryPreferred\",\"connectTimeoutMS\":5000}}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, null, null, null);

        assertEquals("secondaryPreferred", uri.getOptions().getReadPreference().getName());
        assertEquals(5000, uri.getOptions().getConnectTimeout());
        assertEquals("mongodb://127.0.0.1:27017/?readPreference=secondaryPreferred&connectTimeoutMS=5000",
                uri.getURI());
    }

    @Test
    @DisplayName("同名参数按键忽略大小写覆盖（与驱动解析一致）")
    public void testOptionOverrideIsCaseInsensitive() {
        Configuration conf = conf("{\"uri\":\"mongodb://127.0.0.1:27017/?readPreference=secondary\","
                + "\"option\":{\"READPREFERENCE\":\"nearest\"}}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, null, null, null);

        assertEquals("nearest", uri.getOptions().getReadPreference().getName());
        assertFalse(uri.getURI().contains("readPreference=secondary"), "旧值应被替换: " + uri.getURI());
    }

    @Test
    @DisplayName("option 配置 authSource 覆盖拼接连接串的默认鉴权库")
    public void testAuthSourceFromOption() {
        Configuration conf = conf("{" + ADDRESS + ",\"option\":{\"authSource\":\"admin\"}}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, "user", "pass", "mydb");

        assertEquals("mydb", uri.getDatabase());
        assertEquals("admin", uri.getCredentials().getSource());
    }

    @Test
    @DisplayName("option 配置 replicaSet 生效")
    public void testReplicaSetFromOption() {
        Configuration conf = conf("{\"address\":[\"h1:27017\",\"h2:27018\"],"
                + "\"option\":{\"replicaSet\":\"rs0\"}}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, null, null, null);

        assertEquals("rs0", uri.getOptions().getRequiredReplicaSetName());
        assertEquals(Arrays.asList("h1:27017", "h2:27018"), uri.getHosts());
    }

    @Test
    @DisplayName("option 值为数组时按重复键展开：多组 readPreferenceTags")
    public void testListOptionExpandsToRepeatedKeys() {
        Configuration conf = conf("{" + ADDRESS + ",\"option\":{"
                + "\"readPreference\":\"secondaryPreferred\","
                + "\"readPreferenceTags\":[\"dc:ny,rack:1\",\"dc:la\"]}}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, null, null, null);

        List<TagSet> tagSets = ((TaggableReadPreference) uri.getOptions().getReadPreference()).getTagSetList();
        assertEquals(Arrays.asList(
                new TagSet(Arrays.asList(new Tag("dc", "ny"), new Tag("rack", "1"))),
                new TagSet(new Tag("dc", "la"))), tagSets);
    }

    @Test
    @DisplayName("option 值中的特殊字符被编码，驱动解析后还原（标签值含空格）")
    public void testOptionValueEncodedAndRoundTrip() {
        Configuration conf = conf("{" + ADDRESS + ",\"option\":{"
                + "\"readPreference\":\"secondaryPreferred\","
                + "\"readPreferenceTags\":\"dc:New York\"}}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, null, null, null);

        List<TagSet> tagSets = ((TaggableReadPreference) uri.getOptions().getReadPreference()).getTagSetList();
        assertEquals(Collections.singletonList(new TagSet(new Tag("dc", "New York"))), tagSets);
    }

    @Test
    @DisplayName("option 支持数值/布尔取值：connectTimeoutMS、socketTimeoutMS、maxPoolSize")
    public void testNumericAndBooleanOptions() {
        Configuration conf = conf("{" + ADDRESS + ",\"option\":{"
                + "\"connectTimeoutMS\":5000,\"socketTimeoutMS\":60000,\"maxPoolSize\":50}}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, null, null, null);

        assertEquals(5000, uri.getOptions().getConnectTimeout());
        assertEquals(60000, uri.getOptions().getSocketTimeout());
        assertEquals(50, uri.getOptions().getConnectionsPerHost());
    }

    @Test
    @DisplayName("未识别的连接参数由驱动告警忽略，不导致任务失败")
    public void testUnknownOptionIgnored() {
        Configuration conf = conf("{" + ADDRESS + ",\"option\":{\"someUnknownKey\":\"v\"}}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, null, null, null);

        assertEquals("primary", uri.getOptions().getReadPreference().getName());
    }

    // ---------- 非法配置 ----------

    @Test
    @DisplayName("uri 缺少 mongodb:// 前缀时报参数错误")
    public void testInvalidUriRejected() {
        Configuration conf = conf("{\"uri\":\"127.0.0.1:27017\"}");

        DataXException error = assertThrows(DataXException.class,
                () -> MongoUtil.buildMongoClientURI(conf, null, null, null));
        assertEquals("ILLEGAL_PARAMETER_VALUE", error.getErrorCode().getCode());
    }

    @Test
    @DisplayName("配置 option 时 address 缺端口/为空报参数错误")
    public void testInvalidAddressWithOptionRejected() {
        Configuration noPort = conf("{\"address\":[\"127.0.0.1\"],\"option\":{\"replicaSet\":\"rs0\"}}");
        DataXException error = assertThrows(DataXException.class,
                () -> MongoUtil.buildMongoClientURI(noPort, null, null, null));
        assertEquals("ILLEGAL_PARAMETER_VALUE", error.getErrorCode().getCode());

        Configuration empty = conf("{\"address\":[],\"option\":{\"replicaSet\":\"rs0\"}}");
        assertThrows(DataXException.class, () -> MongoUtil.buildMongoClientURI(empty, null, null, null));
    }

    @Test
    @DisplayName("primary 读偏好不允许带标签：驱动拒绝并报参数错误")
    public void testPrimaryWithTagsRejected() {
        Configuration conf = conf("{" + ADDRESS + ",\"option\":{"
                + "\"readPreference\":\"primary\",\"readPreferenceTags\":\"dc:ny\"}}");

        DataXException error = assertThrows(DataXException.class,
                () -> MongoUtil.buildMongoClientURI(conf, null, null, null));
        assertEquals("ILLEGAL_PARAMETER_VALUE", error.getErrorCode().getCode());
    }

    @Test
    @DisplayName("option 不是 map 时报参数错误")
    public void testOptionNotMapRejected() {
        Configuration conf = conf("{" + ADDRESS + ",\"option\":\"readPreference=secondary\"}");

        DataXException error = assertThrows(DataXException.class,
                () -> MongoUtil.createMongoClient(conf, null, null, "admin"));
        assertEquals("ILLEGAL_PARAMETER_VALUE", error.getErrorCode().getCode());
        assertTrue(error.getMessage().contains("map"), "应提示 option 需要是 map: " + error.getMessage());
    }

    @Test
    @DisplayName("uri/option 与 sslMode 同时配置时报参数错误，而不是静默忽略")
    public void testUriOptionConflictWithSslMode() {
        Configuration withUri = conf("{" + ADDRESS + ",\"sslMode\":\"no-authentication\","
                + "\"uri\":\"mongodb://127.0.0.1:27017/\"}");
        DataXException error = assertThrows(DataXException.class,
                () -> MongoUtil.createMongoClient(withUri, null, null, "admin"));
        assertEquals("ILLEGAL_PARAMETER_VALUE", error.getErrorCode().getCode());
        assertTrue(error.getMessage().contains("sslMode"), "应指出冲突项: " + error.getMessage());

        Configuration withOption = conf("{" + ADDRESS + ",\"sslMode\":\"no-authentication\","
                + "\"option\":{\"replicaSet\":\"rs0\"}}");
        assertThrows(DataXException.class, () -> MongoUtil.createMongoClient(withOption, null, null, "admin"));
    }

    // ---------- createMongoClient 全链路（惰性建连，不依赖真实 MongoDB） ----------

    @Test
    @DisplayName("createMongoClient 走 option：客户端 options 反映读偏好/标签/replicaSet")
    public void testCreateMongoClientWithOptions() {
        Configuration conf = conf("{" + ADDRESS + ",\"option\":{"
                + "\"readPreference\":\"secondaryPreferred\","
                + "\"readPreferenceTags\":\"role-cmgo:readonly-group\","
                + "\"replicaSet\":\"rs0\"}}");

        MongoClient client = MongoUtil.createMongoClient(conf, "user", "pass", "admin");
        try {
            ReadPreference rp = client.getMongoClientOptions().getReadPreference();
            assertEquals("secondaryPreferred", rp.getName());
            assertEquals(Collections.singletonList(new TagSet(new Tag("role-cmgo", "readonly-group"))),
                    ((TaggableReadPreference) rp).getTagSetList());
            assertEquals("rs0", client.getMongoClientOptions().getRequiredReplicaSetName());
        } finally {
            client.close();
        }
    }

    @Test
    @DisplayName("createMongoClient 走显式 uri：地址与参数以 uri 为准")
    public void testCreateMongoClientWithUri() {
        Configuration conf = conf("{\"address\":[\"legacyhost:27017\"],"
                + "\"uri\":\"mongodb://127.0.0.1:27017,127.0.0.2:27018/admin?replicaSet=rs0\"}");

        MongoClient client = MongoUtil.createMongoClient(conf, null, null, null);
        try {
            assertEquals(2, client.getAllAddress().size());
            assertEquals("rs0", client.getMongoClientOptions().getRequiredReplicaSetName());
        } finally {
            client.close();
        }
    }

    @Test
    @DisplayName("未配置 uri/option 时保持原有默认行为")
    public void testDefaultBehaviorUnchanged() {
        Configuration conf = conf("{" + ADDRESS + "}");

        MongoClient client = MongoUtil.createMongoClient(conf, null, null, "admin");
        try {
            assertEquals("primary", client.getMongoClientOptions().getReadPreference().getName());
            assertNull(client.getMongoClientOptions().getRequiredReplicaSetName());
        } finally {
            client.close();
        }

        // 空 option 不改变原有路径
        Configuration emptyOption = conf("{" + ADDRESS + ",\"option\":{}}");
        MongoClient legacy = MongoUtil.createMongoClient(emptyOption, null, null, "admin");
        try {
            assertEquals("primary", legacy.getMongoClientOptions().getReadPreference().getName());
        } finally {
            legacy.close();
        }
    }

    @Test
    @DisplayName("uri 中重复出现的 readPreferenceTags 保留，option 只覆盖同名参数")
    public void testRepeatedTagsInUriPreserved() {
        Configuration conf = conf("{\"uri\":\"mongodb://127.0.0.1:27017/?readPreference=secondaryPreferred"
                + "&readPreferenceTags=dc:ny,rack:1&readPreferenceTags=dc:la\","
                + "\"option\":{\"connectTimeoutMS\":3000}}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, null, null, null);

        List<TagSet> tagSets = ((TaggableReadPreference) uri.getOptions().getReadPreference()).getTagSetList();
        assertEquals(Arrays.asList(
                new TagSet(Arrays.asList(new Tag("dc", "ny"), new Tag("rack", "1"))),
                new TagSet(new Tag("dc", "la"))), tagSets);
        assertEquals(3000, uri.getOptions().getConnectTimeout());
    }

    @Test
    @DisplayName("显式 uri 自包含：uri 未带账号时旧 userName/userPassword 不再参与连接")
    public void testUriWithoutCredentialsIgnoresLegacyFields() {
        Configuration conf = conf("{" + ADDRESS + ",\"uri\":\"mongodb://127.0.0.2:27018/admin\"}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, "legacyuser", "legacypass", "legacydb");

        assertNull(uri.getCredentials(), "uri 未带账号时不应注入旧字段账号");
        assertEquals(Collections.singletonList("127.0.0.2:27018"), uri.getHosts());
        assertEquals("admin", uri.getDatabase());
    }

    @Test
    @DisplayName("option 值为嵌套对象时报参数错误，而不是拼出非法参数值")
    public void testNestedOptionValueRejected() {
        Configuration conf = conf("{" + ADDRESS + ",\"option\":{\"connectTimeoutMS\":{\"a\":1}}}");

        DataXException error = assertThrows(DataXException.class,
                () -> MongoUtil.buildMongoClientURI(conf, null, null, null));
        assertEquals("ILLEGAL_PARAMETER_VALUE", error.getErrorCode().getCode());
        assertTrue(error.getMessage().contains("connectTimeoutMS"), "应指出具体参数: " + error.getMessage());
    }

    @Test
    @DisplayName("option 中 null 值跳过，不影响其它参数生效")
    public void testNullOptionValueSkipped() {
        Configuration conf = conf("{" + ADDRESS + ",\"option\":{\"authSource\":null,\"replicaSet\":\"rs0\"}}");

        MongoClientURI uri = MongoUtil.buildMongoClientURI(conf, "user", "pass", "mydb");

        assertEquals("rs0", uri.getOptions().getRequiredReplicaSetName());
        assertEquals("mydb", uri.getCredentials().getSource(), "null 值不应覆盖默认鉴权库");
    }
}
