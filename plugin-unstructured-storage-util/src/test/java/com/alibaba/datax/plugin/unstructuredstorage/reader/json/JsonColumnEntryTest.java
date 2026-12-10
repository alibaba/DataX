package com.alibaba.datax.plugin.unstructuredstorage.reader.json;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * JsonColumnEntry 单元测试
 */
public class JsonColumnEntryTest {

    @Test
    public void testInitSimplePath() {
        JsonColumnEntry entry = new JsonColumnEntry();
        entry.setName("id");
        entry.setJsonPath("$.id");
        entry.setType("LONG");
        entry.init();

        assertFalse(entry.isArrayData());
        assertNotNull(entry.getCompiledPath());
        // 普通路径无 arrayPrefix / subPath
        assertNull(entry.getArrayPrefix());
        assertNull(entry.getArraySubPath());
        assertNull(entry.getCompiledPrefixPath());
        assertNull(entry.getCompiledSubPath());
        // 默认 nullOrInvalidDataAction
        assertEquals("AS_NULL", entry.getNullOrInvalidDataAction());
    }

    @Test
    public void testInitArrayPathWithSubPath() {
        JsonColumnEntry entry = new JsonColumnEntry();
        entry.setJsonPath("$.items[*].price");
        entry.init();

        assertTrue(entry.isArrayData());
        assertEquals("$.items[*]", entry.getArrayPrefix());
        assertEquals(".price", entry.getArraySubPath());
        assertNotNull(entry.getCompiledPrefixPath());
        assertNotNull(entry.getCompiledSubPath());
    }

    @Test
    public void testInitRootArrayPath() {
        JsonColumnEntry entry = new JsonColumnEntry();
        entry.setJsonPath("$[*].id");
        entry.init();

        assertTrue(entry.isArrayData());
        assertEquals("$[*]", entry.getArrayPrefix());
        assertEquals(".id", entry.getArraySubPath());
        assertNotNull(entry.getCompiledSubPath());
    }

    @Test
    public void testInitBareWildcardPath() {
        // 裸 [*]，subPath 为空，compiledSubPath 为 null
        JsonColumnEntry entry = new JsonColumnEntry();
        entry.setJsonPath("$.items[*]");
        entry.init();

        assertTrue(entry.isArrayData());
        assertEquals("$.items[*]", entry.getArrayPrefix());
        assertEquals("", entry.getArraySubPath());
        assertNotNull(entry.getCompiledPrefixPath());
        assertNull(entry.getCompiledSubPath());
    }

    @Test
    public void testInitKeepsExplicitAction() {
        JsonColumnEntry entry = new JsonColumnEntry();
        entry.setJsonPath("$.id");
        entry.setNullOrInvalidDataAction("DEFAULT_VALUE");
        entry.init();
        assertEquals("DEFAULT_VALUE", entry.getNullOrInvalidDataAction());
    }

    @Test
    public void testInitNullJsonPath() {
        // 常量列没有 jsonPath
        JsonColumnEntry entry = new JsonColumnEntry();
        entry.setValue("const");
        entry.init();
        assertFalse(entry.isArrayData());
        assertNull(entry.getCompiledPath());
    }

    @Test
    public void testIsConstant() {
        JsonColumnEntry constEntry = new JsonColumnEntry();
        constEntry.setValue("hello");
        assertTrue(constEntry.isConstant());

        JsonColumnEntry pathEntry = new JsonColumnEntry();
        pathEntry.setJsonPath("$.id");
        assertFalse(pathEntry.isConstant());

        JsonColumnEntry neither = new JsonColumnEntry();
        assertFalse(neither.isConstant());
    }

    @Test
    public void testGettersAndSetters() {
        JsonColumnEntry entry = new JsonColumnEntry();
        entry.setName("col");
        entry.setJsonPath("$.x");
        entry.setType("DATE");
        entry.setFormat("yyyy-MM-dd");
        entry.setNullOrInvalidDataAction("SKIP");
        entry.setDefaultValue("dv");
        entry.setValue("v");
        entry.setArrayData(true);

        assertEquals("col", entry.getName());
        assertEquals("$.x", entry.getJsonPath());
        assertEquals("DATE", entry.getType());
        assertEquals("yyyy-MM-dd", entry.getFormat());
        assertEquals("SKIP", entry.getNullOrInvalidDataAction());
        assertEquals("dv", entry.getDefaultValue());
        assertEquals("v", entry.getValue());
        assertTrue(entry.isArrayData());
    }

    @Test
    public void testToString() {
        JsonColumnEntry entry = new JsonColumnEntry();
        entry.setName("col");
        entry.setJsonPath("$.x");
        String s = entry.toString();
        assertTrue(s.contains("col"));
        assertTrue(s.contains("$.x"));
    }
}
