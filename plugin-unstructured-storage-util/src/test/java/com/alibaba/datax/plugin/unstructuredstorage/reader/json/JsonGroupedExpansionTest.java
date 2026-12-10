package com.alibaba.datax.plugin.unstructuredstorage.reader.json;

import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * 共享 [*] 前缀的多列 ZIP 对齐展开测试。
 *
 * 语义：
 * - 同前缀（共享同一最后 [*]）的多列：按父数组下标 zip，缺失字段为 null。
 * - 不同前缀的 [*] 列：跨轴笛卡尔积。
 * - 非数组列：在每行 broadcast。
 *
 * 这些测试覆盖“按父数组下标对齐”的展开语义，
 * 修复了仅按编码后的 fastjson2 结果做笛卡尔积所导致的 18 行膨胀问题。
 */
public class JsonGroupedExpansionTest {

    // ── 1) 同前缀全字段 zip ──

    @Test
    public void testSamePrefixZip_allFieldsPresent() throws Exception {
        // [{id:1,name:"A"}, {id:2,name:"B"}] 同前缀 $[*]：2 行 zip
        String json = "[{\"id\":1,\"name\":\"A\"},{\"id\":2,\"name\":\"B\"}]";
        List<JsonColumnEntry> columns = Arrays.asList(
                col("id", "$[*].id"),
                col("name", "$[*].name")
        );
        List<String[]> rows = readAll(json, columns);

        assertEquals(2, rows.size());
        assertArrayEquals(new String[]{"1", "A"}, rows.get(0));
        assertArrayEquals(new String[]{"2", "B"}, rows.get(1));
    }

    // ── 2) 同前缀缺失字段 zip → 缺失列为 null ──

    @Test
    public void testSamePrefixZip_missingFieldBecomesNull() throws Exception {
        // 文档示例：第 2 个元素无 name → 第 2 行 name=null
        String json = "[{\"id\":1,\"name\":\"Alice\",\"score\":95.5},"
                + "{\"id\":2,\"score\":88.0},"
                + "{\"id\":3,\"name\":\"Bob\",\"score\":88.0}]";
        List<JsonColumnEntry> columns = Arrays.asList(
                col("id", "$[*].id"),
                col("name", "$[*].name"),
                col("score", "$[*].score")
        );
        List<String[]> rows = readAll(json, columns);

        // 笛卡尔积会得 3×2×3=18 行；正确的 zip 应得 3 行
        assertEquals(3, rows.size());
        assertArrayEquals(new String[]{"1", "Alice", "95.5"}, rows.get(0));
        assertEquals("2", rows.get(1)[0]);
        assertNull("缺失 name 字段应为 null", rows.get(1)[1]);
        assertEquals("88.0", rows.get(1)[2]);
        assertArrayEquals(new String[]{"3", "Bob", "88.0"}, rows.get(2));
    }

    // ── 3) 同前缀嵌套：$.items[*].x + $.items[*].y zip ──

    @Test
    public void testSamePrefixZip_nestedItems() throws Exception {
        String json = "{\"items\":[{\"x\":1,\"y\":2},{\"x\":3},{\"x\":5,\"y\":6}]}";
        List<JsonColumnEntry> columns = Arrays.asList(
                col("x", "$.items[*].x"),
                col("y", "$.items[*].y")
        );
        List<String[]> rows = readAll(json, columns);

        assertEquals(3, rows.size());
        assertArrayEquals(new String[]{"1", "2"}, rows.get(0));
        assertEquals("3", rows.get(1)[0]);
        assertNull(rows.get(1)[1]);
        assertArrayEquals(new String[]{"5", "6"}, rows.get(2));
    }

    // ── 4) 综合：同前缀 zip + 不同前缀笛卡尔积 + 标量 broadcast ──

    @Test
    public void testMixed_zipPlusCartesianPlusBroadcast() throws Exception {
        // 列：
        //   - $.scalar         标量列
        //   - $.users[*].name  同前缀组(A)
        //   - $.users[*].age   同前缀组(A)
        //   - $.tags[*]        不同前缀的单列 [*] 轴(B)
        // 数据：users 2 个（其中第 2 个无 age），tags 2 个
        // 预期：A 轴 2 行 zip，B 轴 2 行，标量 broadcast → 2×2 = 4 行
        String json = "{"
                + "\"scalar\":\"S\","
                + "\"users\":[{\"name\":\"a\",\"age\":1},{\"name\":\"b\"}],"
                + "\"tags\":[\"t1\",\"t2\"]"
                + "}";
        List<JsonColumnEntry> columns = Arrays.asList(
                col("scalar", "$.scalar"),
                col("name", "$.users[*].name"),
                col("age", "$.users[*].age"),
                col("tag", "$.tags[*]")
        );
        List<String[]> rows = readAll(json, columns);

        assertEquals(4, rows.size());
        // 每行 scalar 都是 "S"
        for (String[] r : rows) {
            assertEquals("S", r[0]);
        }
        // 收集 (name, age, tag) 三元组比对，不依赖具体笛卡尔遍历顺序
        java.util.Set<String> got = new java.util.HashSet<>();
        for (String[] r : rows) {
            got.add(r[1] + "|" + r[2] + "|" + r[3]);
        }
        java.util.Set<String> expected = new java.util.HashSet<>(Arrays.asList(
                "a|1|t1",
                "a|1|t2",
                "b|null|t1",
                "b|null|t2"
        ));
        assertEquals(expected, got);
    }

    // ── 5) 同前缀单列退化 → 仍按数组展开 ──

    @Test
    public void testSamePrefixSingleColumn_actsAsSingleAxis() throws Exception {
        // 单列 $[*].id：单列轴 → 3 行
        String json = "[{\"id\":1},{\"id\":2},{\"id\":3}]";
        List<JsonColumnEntry> columns = java.util.Collections.singletonList(
                col("id", "$[*].id")
        );
        List<String[]> rows = readAll(json, columns);

        assertEquals(3, rows.size());
        assertEquals("1", rows.get(0)[0]);
        assertEquals("2", rows.get(1)[0]);
        assertEquals("3", rows.get(2)[0]);
    }

    // ── 6) 同前缀 zip 走 JsonlReader 也成立（每行独立分组对齐） ──

    @Test
    public void testSamePrefixZip_inJsonl() throws Exception {
        String jsonl = "[{\"id\":1,\"name\":\"A\"},{\"id\":2}]\n"
                + "[{\"id\":10,\"name\":\"X\"},{\"id\":20,\"name\":\"Y\"}]\n";
        BufferedReader reader = new BufferedReader(new StringReader(jsonl));
        List<JsonColumnEntry> columns = Arrays.asList(
                col("id", "$[*].id"),
                col("name", "$[*].name")
        );
        JsonlReaderImpl jsonlReader = new JsonlReaderImpl(reader, columns);

        List<String[]> rows = new ArrayList<>();
        String[] r;
        while ((r = jsonlReader.readOneRecord()) != null) {
            rows.add(r);
        }
        jsonlReader.close();

        // 第 1 行展开 2 条；第 2 行展开 2 条；共 4 条
        assertEquals(4, rows.size());
        assertArrayEquals(new String[]{"1", "A"}, rows.get(0));
        assertEquals("2", rows.get(1)[0]);
        assertNull(rows.get(1)[1]);
        assertArrayEquals(new String[]{"10", "X"}, rows.get(2));
        assertArrayEquals(new String[]{"20", "Y"}, rows.get(3));
    }

    // ── helpers ──

    private static JsonColumnEntry col(String name, String jsonPath) {
        JsonColumnEntry entry = new JsonColumnEntry();
        entry.setName(name);
        entry.setJsonPath(jsonPath);
        entry.init();
        return entry;
    }

    private static List<String[]> readAll(String json, List<JsonColumnEntry> columns) throws Exception {
        InputStream in = new ByteArrayInputStream(json.getBytes("UTF-8"));
        JsonReaderImpl r = new JsonReaderImpl(in, columns);
        List<String[]> rows = new ArrayList<>();
        String[] row;
        while ((row = r.readOneRecord()) != null) {
            rows.add(row);
        }
        r.close();
        return rows;
    }
}
