package com.alibaba.datax.plugin.unstructuredstorage.reader.json;

import org.junit.Test;

import static org.junit.Assert.*;

/**
 * JsonPathExtractor 单元测试
 */
public class JsonPathExtractorTest {

    @Test
    public void testExtractSimplePath() {
        String json = "{\"id\": 1, \"name\": \"test\"}";
        assertEquals("1", JsonPathExtractor.extract(json, "$.id"));
        assertEquals("test", JsonPathExtractor.extract(json, "$.name"));
    }

    @Test
    public void testExtractNestedPath() {
        String json = "{\"user\": {\"name\": \"Alice\", \"age\": 30}}";
        assertEquals("Alice", JsonPathExtractor.extract(json, "$.user.name"));
        assertEquals("30", JsonPathExtractor.extract(json, "$.user.age"));
    }

    @Test
    public void testExtractArrayPath() {
        String json = "{\"items\": [{\"id\": 1}, {\"id\": 2}, {\"id\": 3}]}";
        String result = JsonPathExtractor.extract(json, "$.items[*].id");
        assertNotNull(result);
        assertTrue(result.startsWith("["));
        assertTrue(result.contains("1"));
        assertTrue(result.contains("2"));
        assertTrue(result.contains("3"));
    }

    @Test
    public void testExtractArrayPathMissingField() {
        // 路径中的字段 cv 在每个元素都不存在,fastjson2 返回空数组
        String json = "{\"items\": [{\"id\": 1}, {\"id\": 2}, {\"id\": 3}]}";
        String result = JsonPathExtractor.extract(json, "$.items[*].cv");
        assertEquals("[]", result);
    }

    @Test
    public void testExtractArrayPathWithNullElement() {
        // fastjson2 在 $.items[*].id 上会过滤掉 null,返回 [1,3]
        String json = "{\"items\": [{\"id\": 1}, {\"id\": null}, {\"id\": 3}]}";
        String result = JsonPathExtractor.extract(json, "$.items[*].id");
        assertEquals("[1,3]", result);
    }

    @Test
    public void testExtractRootArrayPath() {
        String json = "[{\"name\": \"a\"}, {\"name\": \"b\"}]";
        String result = JsonPathExtractor.extract(json, "$[*].name");
        assertNotNull(result);
        assertTrue(result.startsWith("["));
    }

    @Test
    public void testRootArrayWithSingleIdPathShouldReturnNull() {
        // 根数组 + $.id 应该读不到数据，因为根是数组而非对象
        String json = "[{\"id\":1},{\"id\":2}]";
        String result = JsonPathExtractor.extract(json, "$.id");
        assertNull(result);
    }

    @Test
    public void testRootArrayWithWildcardIdPathShouldExpand() {
        // 根数组 + $[*].id 应该展开为多行数据
        String json = "[{\"id\":1},{\"id\":2}]";
        String result = JsonPathExtractor.extract(json, "$[*].id");
        assertNotNull(result);
        assertEquals("[1,2]", result);
    }

    @Test
    public void testExtractPathNotExist() {
        String json = "{\"id\": 1}";
        assertNull(JsonPathExtractor.extract(json, "$.name"));
    }

    @Test
    public void testExtractNullInput() {
        assertNull(JsonPathExtractor.extract(null, "$.id"));
        assertNull(JsonPathExtractor.extract("{}", null));
    }

    @Test(expected = RuntimeException.class)
    public void testExtractInvalidJson() {
        JsonPathExtractor.extract("not a json", "$.id");
    }

    @Test
    public void testExtractWithNullValue() {
        String json = "{\"id\": null}";
        assertNull(JsonPathExtractor.extract(json, "$.id"));
    }

    @Test
    public void testExtractBoolean() {
        String json = "{\"active\": true, \"deleted\": false}";
        assertEquals("true", JsonPathExtractor.extract(json, "$.active"));
        assertEquals("false", JsonPathExtractor.extract(json, "$.deleted"));
    }

    @Test
    public void testExtractNumber() {
        String json = "{\"int\": 123, \"double\": 123.45, \"negative\": -100}";
        assertEquals("123", JsonPathExtractor.extract(json, "$.int"));
        assertEquals("123.45", JsonPathExtractor.extract(json, "$.double"));
        assertEquals("-100", JsonPathExtractor.extract(json, "$.negative"));
    }

    @Test
    public void testExtractFromParsedObject() {
        Object obj = com.alibaba.fastjson2.JSON.parse("{\"id\": 1, \"name\": \"test\"}");
        assertEquals("1", JsonPathExtractor.extract(obj, "$.id"));
        assertEquals("test", JsonPathExtractor.extract(obj, "$.name"));
    }

    @Test
    public void testExtractFromObjectNullInput() {
        assertNull(JsonPathExtractor.extract((Object) null, "$.id"));
        Object obj = com.alibaba.fastjson2.JSON.parse("{}");
        assertNull(JsonPathExtractor.extract(obj, (String) null));
    }

    @Test(expected = RuntimeException.class)
    public void testExtractFromObjectInvalidPath() {
        Object obj = com.alibaba.fastjson2.JSON.parse("{\"id\":1}");
        // 非法 JSONPath 语法触发异常
        JsonPathExtractor.extract(obj, "$.[[[");
    }

    @Test
    public void testExtractWithClassStringPath() {
        String json = "{\"name\": \"alice\"}";
        // 命中字符串值
        assertEquals("alice", JsonPathExtractor.extract(json, "$.name", String.class));
    }

    @Test
    public void testExtractWithClassConvertToString() {
        String json = "{\"id\": 123}";
        // result 是 Integer/Long，clazz=String → 调 toString
        assertEquals("123", JsonPathExtractor.extract(json, "$.id", String.class));
    }

    @Test
    public void testExtractWithClassMatchingType() {
        String json = "{\"id\": 123}";
        // result 已是 Long/Integer 实例
        Object v = JsonPathExtractor.extract(json, "$.id", Number.class);
        assertNotNull(v);
        assertEquals(123L, ((Number) v).longValue());
    }

    @Test
    public void testExtractWithClassPathNotExist() {
        String json = "{\"id\": 1}";
        assertNull(JsonPathExtractor.extract(json, "$.missing", String.class));
    }

    @Test
    public void testExtractWithClassNullInput() {
        assertNull(JsonPathExtractor.extract(null, "$.id", String.class));
        assertNull(JsonPathExtractor.extract("{}", null, String.class));
    }

    @Test
    public void testExtractWithClassTypeMismatchReturnsNull() {
        String json = "{\"name\": \"abc\"}";
        // 字符串无法转 Number，且 clazz != String → null
        assertNull(JsonPathExtractor.extract(json, "$.name", Number.class));
    }

    @Test
    public void testExtractWithClassInvalidJsonReturnsNull() {
        // 3-arg 重载吞掉异常返回 null
        assertNull(JsonPathExtractor.extract("not json", "$.id", String.class));
    }
}
