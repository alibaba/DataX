package com.alibaba.datax.plugin.unstructuredstorage.reader.json;

import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.*;

/**
 * JsonRecordExpander 单元测试
 */
public class JsonRecordExpanderTest {

    @Test
    public void testExpandSingleArrayColumn() {
        String[] sourceLine = {"[1,2,3]", "name"};
        List<JsonColumnEntry> columns = Arrays.asList(
                createArrayColumn("ids", "$.ids[*]"),
                createColumn("name", "$.name")
        );

        List<String[]> result = JsonRecordExpander.expand(sourceLine, columns);

        assertEquals(3, result.size());
        assertEquals("1", result.get(0)[0]);
        assertEquals("name", result.get(0)[1]);
        assertEquals("2", result.get(1)[0]);
        assertEquals("name", result.get(1)[1]);
        assertEquals("3", result.get(2)[0]);
        assertEquals("name", result.get(2)[1]);
    }

    @Test
    public void testExpandMultipleArrayColumns() {
        // 2×2=4 笛卡尔积
        String[] sourceLine = {"[1,2]", "[\"a\",\"b\"]", "name"};
        List<JsonColumnEntry> columns = Arrays.asList(
                createArrayColumn("ids", "$.ids[*]"),
                createArrayColumn("values", "$.values[*]"),
                createColumn("name", "$.name")
        );

        List<String[]> result = JsonRecordExpander.expand(sourceLine, columns);

        assertEquals(4, result.size());
        assertEquals("1", result.get(0)[0]);
        assertEquals("a", result.get(0)[1]);
        assertEquals("name", result.get(0)[2]);
        assertEquals("1", result.get(1)[0]);
        assertEquals("b", result.get(1)[1]);
        assertEquals("name", result.get(1)[2]);
        assertEquals("2", result.get(2)[0]);
        assertEquals("a", result.get(2)[1]);
        assertEquals("name", result.get(2)[2]);
        assertEquals("2", result.get(3)[0]);
        assertEquals("b", result.get(3)[1]);
        assertEquals("name", result.get(3)[2]);
    }

    @Test
    public void testExpandNormalColumnRepeated() {
        String[] sourceLine = {"value1", "[1,2,3]"};
        List<JsonColumnEntry> columns = Arrays.asList(
                createColumn("name", "$.name"),
                createArrayColumn("ids", "$.ids[*]")
        );

        List<String[]> result = JsonRecordExpander.expand(sourceLine, columns);

        assertEquals(3, result.size());
        // Normal column should be repeated in all rows
        assertEquals("value1", result.get(0)[0]);
        assertEquals("value1", result.get(1)[0]);
        assertEquals("value1", result.get(2)[0]);
    }

    @Test
    public void testExpandArrayLengthMismatch() {
        // 3×2=6 笛卡尔积，不等长不影响
        String[] sourceLine = {"[1,2,3]", "[\"a\",\"b\"]"};
        List<JsonColumnEntry> columns = Arrays.asList(
                createArrayColumn("ids", "$.ids[*]"),
                createArrayColumn("values", "$.values[*]")
        );

        List<String[]> result = JsonRecordExpander.expand(sourceLine, columns);

        assertEquals(6, result.size());
        assertEquals("1", result.get(0)[0]);
        assertEquals("a", result.get(0)[1]);
        assertEquals("1", result.get(1)[0]);
        assertEquals("b", result.get(1)[1]);
        assertEquals("2", result.get(2)[0]);
        assertEquals("a", result.get(2)[1]);
        assertEquals("2", result.get(3)[0]);
        assertEquals("b", result.get(3)[1]);
        assertEquals("3", result.get(4)[0]);
        assertEquals("a", result.get(4)[1]);
        assertEquals("3", result.get(5)[0]);
        assertEquals("b", result.get(5)[1]);
    }

    @Test
    public void testExpandNoArrayColumns() {
        String[] sourceLine = {"value1", "value2"};
        List<JsonColumnEntry> columns = Arrays.asList(
                createColumn("name", "$.name"),
                createColumn("value", "$.value")
        );

        List<String[]> result = JsonRecordExpander.expand(sourceLine, columns);

        // No expansion needed, should return single record
        assertEquals(1, result.size());
        assertArrayEquals(sourceLine, result.get(0));
    }

    @Test
    public void testNeedsExpand() {
        List<JsonColumnEntry> withArray = Arrays.asList(
                createArrayColumn("ids", "$.items[*].id"),
                createColumn("name", "$.name")
        );
        assertTrue(JsonRecordExpander.needsExpand(withArray));

        List<JsonColumnEntry> withoutArray = Arrays.asList(
                createColumn("id", "$.id"),
                createColumn("name", "$.name")
        );
        assertFalse(JsonRecordExpander.needsExpand(withoutArray));

        assertFalse(JsonRecordExpander.needsExpand(null));
        assertFalse(JsonRecordExpander.needsExpand(Collections.emptyList()));
    }

    @Test
    public void testExpandEmptyArray() {
        String[] sourceLine = {"[]", "name"};
        List<JsonColumnEntry> columns = Arrays.asList(
                createArrayColumn("ids", "$.ids[*]"),
                createColumn("name", "$.name")
        );

        List<String[]> result = JsonRecordExpander.expand(sourceLine, columns);

        // Empty array results in single record with empty string representation
        assertEquals(1, result.size());
        assertEquals("name", result.get(0)[1]);
    }

    @Test
    public void testExpandNullArray() {
        String[] sourceLine = {null, "name"};
        List<JsonColumnEntry> columns = Arrays.asList(
                createArrayColumn("ids", "$.ids[*]"),
                createColumn("name", "$.name")
        );

        List<String[]> result = JsonRecordExpander.expand(sourceLine, columns);

        // Null array should result in single record
        assertEquals(1, result.size());
        assertNull(result.get(0)[0]);
        assertEquals("name", result.get(0)[1]);
    }

    private JsonColumnEntry createColumn(String name, String jsonPath) {
        JsonColumnEntry entry = new JsonColumnEntry();
        entry.setName(name);
        entry.setJsonPath(jsonPath);
        entry.init();
        return entry;
    }

    private JsonColumnEntry createArrayColumn(String name, String jsonPath) {
        JsonColumnEntry entry = new JsonColumnEntry();
        entry.setName(name);
        entry.setJsonPath(jsonPath);
        entry.init();
        return entry;
    }
}
