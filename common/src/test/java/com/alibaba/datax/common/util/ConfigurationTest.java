package com.alibaba.datax.common.util;

import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.fastjson2.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Configuration 是 DataX 所有插件读取作业配置的入口，这里以 JSON 作业配置的几个核心场景
 * （读取、默认值、类型转换、构造、合并、克隆）作为行为护栏。
 */
public class ConfigurationTest {

    private static final String SAMPLE_JSON = "{\n" +
            "  \"job\": {\n" +
            "    \"setting\": {\"speed\": {\"channel\": 3, \"byte\": 1048576}},\n" +
            "    \"content\": [\n" +
            "      {\"reader\": {\"name\": \"streamreader\"}, \"writer\": {\"name\": \"streamwriter\"}}\n" +
            "    ]\n" +
            "  },\n" +
            "  \"common\": {\"column\": {\"encoding\": \"UTF-8\"}}\n" +
            "}";

    private static final String USER_JSON =
            "{\"users\":[{\"name\":\"user1\",\"age\":18},{\"name\":\"user2\"}]}";

    private Configuration configuration;

    @BeforeEach
    public void setUp() {
        configuration = Configuration.from(SAMPLE_JSON);
    }

    @AfterEach
    public void tearDown() {
        System.clearProperty("dataxTestConfigVariable");
        System.clearProperty("dataxTestConfigVariable.db.name");
    }

    @Test
    @DisplayName("按 path 读取标量值，支持嵌套对象与数组下标")
    public void testGetNestedValues() {
        assertEquals("streamreader", configuration.getString("job.content[0].reader.name"));
        assertEquals(Integer.valueOf(3), configuration.getInt("job.setting.speed.channel"));
        assertEquals(Long.valueOf(1048576L), configuration.getLong("job.setting.speed.byte"));
        assertEquals("UTF-8", configuration.getString("common.column.encoding"));
        // 缺失的 path 一律返回 null，而不是抛异常
        assertNull(configuration.get("job.not.exists"));
        assertNull(configuration.getString("job.not.exists"));
    }

    @Test
    @DisplayName("缺失 key 的查找直接返回 null，内部不再抛异常（issue #537）")
    public void testMissingKeyLookupDoesNotThrow() {
        Configuration conf = Configuration.from("{\"a\": {\"b\": 1}, \"nul\": null}");

        // 叶子 key 缺失：查找直接返回 null，不抛异常
        assertNull(conf.findObject("a.missing"));
        // 中间节点缺失：后续路径必然也不存在，直接返回 null
        assertNull(conf.findObject("a.missing.deeper"));
        // 顶层 key 缺失
        assertNull(conf.findObject("missing"));
        // key 存在但值为 null
        assertNull(conf.findObject("nul"));

        // 节点类型不匹配（b 是数字而非 Map）时，公开 API 的行为不变：返回 null
        assertNull(conf.get("a.b.c"));

        // 公开 API 的行为不变：缺失 path 返回 null，取默认值
        assertNull(conf.get("a.missing"));
        assertNull(conf.getString("a.missing"));
        assertEquals("fallback", conf.getString("a.missing", "fallback"));
    }

    @Test
    @DisplayName("获取子 Configuration、List 与 Map 视图")
    public void testGetCompositeValues() {
        Configuration job = configuration.getConfiguration("job");
        assertNotNull(job);
        assertEquals("streamreader", job.getString("content[0].reader.name"));

        List<Configuration> contents = configuration.getListConfiguration("job.content");
        assertEquals(1, contents.size());
        assertEquals("streamwriter", contents.get(0).getString("writer.name"));

        assertNull(configuration.getList("job.content[0].reader.columns"));

        Map<String, Object> speed = configuration.getMap("job.setting.speed");
        assertEquals(3, speed.get("channel"));
        assertEquals(1048576, speed.get("byte"));

        Map<String, Configuration> speedConf = configuration.getMapConfiguration("job.setting.speed");
        assertEquals(2, speedConf.size());
        assertEquals(Integer.valueOf(3), speedConf.get("channel").get(""));
    }

    @Test
    @DisplayName("默认值只在 path 缺失时生效")
    public void testDefaultValues() {
        assertEquals("fallback", configuration.getString("job.missing", "fallback"));
        assertEquals("streamreader", configuration.getString("job.content[0].reader.name", "fallback"));
        assertEquals(5, configuration.getInt("job.missing", 5).intValue());
        assertEquals(9L, configuration.getLong("job.missing", 9L).longValue());
        assertEquals(1.5d, configuration.getDouble("job.missing", 1.5d), 0.0001d);
        assertTrue(configuration.getBool("job.missing", true));
        assertEquals('x', configuration.getChar("job.missing", 'x').charValue());
    }

    @Test
    @DisplayName("JSON 中的布尔、字符、浮点值按 String 语义转换")
    public void testTypeConversion() {
        Configuration conf = Configuration.from(
                "{\"a\": true, \"b\": false, \"c\": \"Y\", \"d\": 1.25, \"e\": \"12\", \"f\": \"\"}");
        assertTrue(conf.getBool("a"));
        assertFalse(conf.getBool("b"));
        assertEquals('Y', conf.getChar("c").charValue());
        assertEquals(1.25d, conf.getDouble("d"), 0.0001d);
        assertEquals(Integer.valueOf(12), conf.getInt("e"));
        // 空串无法转换成数字时抛 CONFIG_ERROR
        DataXException e = assertThrows(DataXException.class, () -> conf.getInt("c"));
        assertEquals(CommonErrorCode.CONFIG_ERROR, e.getErrorCode());
    }

    @Test
    @DisplayName("非法布尔值应抛出 CONFIG_ERROR")
    public void testGetBoolWithInvalidValue() {
        Configuration conf = Configuration.from("{\"flag\": \"yes\"}");
        DataXException e = assertThrows(DataXException.class, () -> conf.getBool("flag"));
        assertEquals(CommonErrorCode.CONFIG_ERROR, e.getErrorCode());
    }

    @Test
    @DisplayName("必填参数为空/留白时抛出指定错误码")
    public void testNecessaryValue() {
        Configuration conf = Configuration.from("{\"blank\": \"  \"}");
        assertEquals("V", Configuration.from("{\"key\": \"V\"}")
                .getNecessaryValue("key", CommonErrorCode.CONFIG_ERROR));

        DataXException e = assertThrows(DataXException.class,
                () -> conf.getNecessaryValue("blank", CommonErrorCode.CONFIG_ERROR));
        assertEquals(CommonErrorCode.CONFIG_ERROR, e.getErrorCode());

        DataXException e2 = assertThrows(DataXException.class,
                () -> conf.getNecessaryBool("missing", CommonErrorCode.CONFIG_ERROR));
        assertEquals(CommonErrorCode.CONFIG_ERROR, e2.getErrorCode());
    }

    @Test
    @DisplayName("非法 JSON 与空白 JSON 都抛出 CONFIG_ERROR")
    public void testInvalidJson() {
        DataXException e1 = assertThrows(DataXException.class, () -> Configuration.from(""));
        assertEquals(CommonErrorCode.CONFIG_ERROR, e1.getErrorCode());

        DataXException e2 = assertThrows(DataXException.class, () -> Configuration.from("{not-json}"));
        assertEquals(CommonErrorCode.CONFIG_ERROR, e2.getErrorCode());
    }

    @Test
    @DisplayName("Configuration.from 支持 Map、List 和系统变量占位符")
    public void testFromCompositeAndVariable() {
        Map<String, Object> map = new HashMap<String, Object>();
        map.put("name", "map-config");
        assertEquals("map-config", Configuration.from(map).getString("name"));

        List<Object> list = new ArrayList<Object>();
        list.add("first");
        assertEquals("first", Configuration.from(list).getString("[0]"));

        System.setProperty("dataxTestConfigVariable", "resolved-value");
        assertEquals("resolved-value",
                Configuration.from("{\"v\": \"${dataxTestConfigVariable}\"}").getString("v"));
        // 未定义的变量保持原样，便于用户排查
        assertEquals("${dataxTestConfigVariableUndefined}",
                Configuration.from("{\"v\": \"${dataxTestConfigVariableUndefined}\"}").getString("v"));
    }

    @Test
    @DisplayName("Configuration.from 支持带点号的变量占位符，未定义时保持原样")
    public void testFromDottedVariable() {
        System.setProperty("dataxTestConfigVariable.db.name", "orders");
        assertEquals("orders",
                Configuration.from("{\"v\": \"${dataxTestConfigVariable.db.name}\"}").getString("v"));
        assertEquals("orders",
                Configuration.from("{\"v\": \"$dataxTestConfigVariable.db.name\"}").getString("v"));
        assertEquals("jdbc:mysql://h:3306/orders",
                Configuration.from("{\"v\": \"jdbc:mysql://h:3306/${dataxTestConfigVariable.db.name}\"}")
                        .getString("v"));
        assertEquals("${dataxTestConfigVariable.db.nameUndefined}",
                Configuration.from("{\"v\": \"${dataxTestConfigVariable.db.nameUndefined}\"}").getString("v"));
    }

    @Test
    @DisplayName("set 支持新增与覆盖嵌套路径，remove 返回旧值")
    public void testSetAndRemove() {
        Configuration conf = Configuration.newDefault();
        conf.set("a.b.c", 1);
        assertEquals(Integer.valueOf(1), conf.getInt("a.b.c"));

        conf.set("a.b.c", 2);
        assertEquals(Integer.valueOf(2), conf.getInt("a.b.c"));

        conf.set("a.b.list[0]", "zero");
        conf.set("a.b.list[1]", "one");
        assertEquals("one", conf.getString("a.b.list[1]"));

        assertEquals(Integer.valueOf(2), conf.remove("a.b.c"));
        assertNull(conf.get("a.b.c"));
        assertThrows(DataXException.class, () -> conf.remove("a.b.not.exists"));
    }

    @Test
    @DisplayName("getKeys 返回所有叶子节点路径")
    public void testGetKeys() {
        Configuration conf = Configuration.from("{\"a\": {\"b\": {\"c\": [0, 1]}}, \"x\": \"y\"}");
        Set<String> keys = conf.getKeys();
        assertEquals(new HashSet<String>(Arrays.asList(
                "a.b.c[0]", "a.b.c[1]", "x")), keys);
    }

    @Test
    @DisplayName("merge 的两种冲突策略：覆盖与保留")
    public void testMerge() {
        Configuration target = Configuration.from("{\"a\": \"old\", \"b\": \"keep\"}");
        Configuration another = Configuration.from("{\"a\": \"new\", \"c\": \"added\"}");

        Configuration overridden = target.clone().merge(another, true);
        assertEquals("new", overridden.getString("a"));
        assertEquals("keep", overridden.getString("b"));
        assertEquals("added", overridden.getString("c"));

        Configuration keepOld = target.clone().merge(another, false);
        assertEquals("old", keepOld.getString("a"));
        assertEquals("keep", keepOld.getString("b"));
        assertEquals("added", keepOld.getString("c"));
    }

    @Test
    @DisplayName("clone 是深拷贝，修改副本不影响原对象，并保留敏感 path 集合")
    public void testCloneIsDeepCopy() {
        Configuration original = Configuration.from(SAMPLE_JSON);
        original.addSecretKeyPath("job.content[0].reader.password");
        Configuration copy = original.clone();

        copy.set("job.setting.speed.channel", 99);
        assertEquals(Integer.valueOf(3), original.getInt("job.setting.speed.channel"));
        assertEquals(Integer.valueOf(99), copy.getInt("job.setting.speed.channel"));

        assertTrue(copy.isSecretPath("job.content[0].reader.password"));
        assertTrue(copy.getSecretKeyPathSet().contains("job.content[0].reader.password"));
        assertFalse(original.isSecretPath("job.setting.speed.channel"));

        Set<String> paths = new HashSet<String>();
        paths.add("job.content[0].writer.password");
        copy.setSecretKeyPathSet(paths);
        assertTrue(copy.isSecretPath("job.content[0].writer.password"));
        assertFalse(copy.isSecretPath("job.content[0].reader.password"));
    }

    @Test
    @DisplayName("toJSON/beautify 输出可被再次解析，toString 等价于 toJSON")
    public void testJsonRoundTrip() {
        Configuration parsed = Configuration.from(configuration.toJSON());
        assertEquals(configuration.getString("job.content[0].reader.name"),
                parsed.getString("job.content[0].reader.name"));
        assertEquals(configuration.getInt("job.setting.speed.channel"),
                parsed.getInt("job.setting.speed.channel"));
        assertEquals(configuration.toJSON(), configuration.toString());
        assertTrue(configuration.beautify().contains("\"streamreader\""));
        assertNotNull(configuration.getInternal());
        assertNotEquals(0, configuration.getKeys().size());
    }

    @Test
    @DisplayName("newDefault 返回空配置对象")
    public void testNewDefault() {
        Configuration empty = Configuration.newDefault();
        assertNotNull(empty.getInternal());
        assertTrue(empty.getKeys().isEmpty());
        assertNull(empty.get("anything"));
    }

    @Test
    @DisplayName("getList 指定 POJO 类型时按 JSON 反序列化，而不是返回 JSONObject")
    public void testGetListWithPojoType() {
        Configuration conf = Configuration.from(USER_JSON);

        List<TestUser> users = conf.getList("users", TestUser.class);
        assertEquals(2, users.size());
        assertEquals("user1", users.get(0).getName());
        assertEquals(18, users.get(0).getAge());
        assertEquals("user2", users.get(1).getName());

        // 默认值重载走同一条路径
        assertEquals("user1",
                conf.getList("users", new ArrayList<TestUser>(), TestUser.class).get(0).getName());
        assertEquals("fallback", conf.getList("missing",
                new ArrayList<TestUser>(Arrays.asList(new TestUser("fallback"))), TestUser.class)
                .get(0).getName());

        // path 不存在时仍然返回 null，不因目标类型是 POJO 而变化
        assertNull(conf.getList("missing", TestUser.class));
    }

    @Test
    @DisplayName("getList 对 JSON 原生类型保持原有语义：不转换元素")
    public void testGetListKeepsLegacyBehaviorForJsonNativeTypes() {
        Configuration conf = Configuration.from("{\"str\":[\"a\",\"b\"],"
                + "\"obj\":[{\"name\":\"u1\"}],\"num\":[1,2],\"big\":[2147483648],"
                + "\"nested\":[[1,2]]}");

        // String：元素原样返回
        assertEquals(Arrays.asList("a", "b"), conf.getList("str", String.class));

        // Map / Object / JSONObject：元素仍是配置里的 JSONObject，可以直接强转
        for (Class<?> t : new Class<?>[]{Map.class, Object.class, JSONObject.class}) {
            assertTrue((Object) conf.getList("obj", t).get(0) instanceof JSONObject);
        }

        // List 目标类型由 Collection 白名单覆盖，嵌套数组仍是 JSONArray
        assertTrue((Object) conf.getList("nested", List.class).get(0) instanceof List);

        // Integer：不做窄化，Long 仍是 Long（与历史行为一致）
        assertTrue((Object) conf.getList("big", Integer.class).get(0) instanceof Long);
        assertEquals(Arrays.asList(1, 2), conf.getList("num", Integer.class));

        // String 目标类型遇到对象元素：仍沿用旧语义（元素是 JSONObject，不转成 JSON 文本）
        assertTrue((Object) conf.getList("obj", String.class).get(0) instanceof JSONObject);

        // 目标类型已匹配时返回同一个实例，而不是深拷贝
        TestUser inline = new TestUser("inline");
        Configuration own = Configuration.newDefault();
        own.set("users", Arrays.asList(inline));
        assertSame(inline, own.getList("users", Object.class).get(0));
        assertEquals("inline", own.getList("users", TestUser.class).get(0).getName());
        assertNotSame(inline, own.getList("users", TestUser.class).get(0));
    }

    /** getList 目标类型为自定义 POJO 时的载体 */
    public static class TestUser {
        private String name;
        private int age;

        public TestUser() {
        }

        public TestUser(String name) {
            this.name = name;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public int getAge() {
            return age;
        }

        public void setAge(int age) {
            this.age = age;
        }
    }
}