package com.alibaba.datax.plugin.unstructuredstorage.reader.json;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/**
 * JsonColumnAction 枚举单元测试。
 * 注: 该枚举目前未被 main 代码引用(死代码), 仅覆盖 values()/valueOf()。
 */
public class JsonColumnActionTest {

    @Test
    public void testValues() {
        JsonColumnAction[] values = JsonColumnAction.values();
        assertEquals(4, values.length);
    }

    @Test
    public void testValueOfRoundTrip() {
        for (JsonColumnAction action : JsonColumnAction.values()) {
            assertNotNull(action.name());
            assertEquals(action, JsonColumnAction.valueOf(action.name()));
        }
    }

    @Test
    public void testEachConstant() {
        assertEquals("AS_NULL", JsonColumnAction.AS_NULL.name());
        assertEquals("DEFAULT_VALUE", JsonColumnAction.DEFAULT_VALUE.name());
        assertEquals("DIRTY_DATA", JsonColumnAction.DIRTY_DATA.name());
        assertEquals("SKIP", JsonColumnAction.SKIP.name());
    }
}
