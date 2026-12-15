package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.transformer.Transformer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TransformerRegistry 保存内置（dx_ 前缀）与本地 jar 扩展（非 dx_ 前缀）的 transformer，
 * 命名规则和重复注册校验是插件生态的兼容性约束。
 */
public class TransformerRegistryTest {

    @Test
    @DisplayName("内置 transformer 全部注册成功")
    public void testNativeTransformersRegistered() {
        List<String> names = Arrays.asList(
                "dx_substr", "dx_pad", "dx_replace", "dx_regex_replace", "dx_concat",
                "dx_upper_case", "dx_lower_case", "dx_filter", "dx_groovy", "dx_digest");
        assertTrue(TransformerRegistry.getAllSuportTransformer().containsAll(names),
                "missing native transformer in " + TransformerRegistry.getAllSuportTransformer());

        for (String name : names) {
            TransformerInfo info = TransformerRegistry.getTransformer(name);
            assertNotNull(info, name);
            assertTrue(info.isNative(), name);
            assertEquals(name, info.getTransformer().getTransformerName());
        }
    }

    @Test
    @DisplayName("查询不存在的 transformer 返回 null")
    public void testGetNotExists() {
        assertFalse(TransformerRegistry.getAllSuportTransformer().contains("not_exists"));
        assertNull(TransformerRegistry.getTransformer("not_exists"));
    }

    @Test
    @DisplayName("内置 transformer 必须以 dx_ 开头")
    public void testNativeNameMustStartWithDx() {
        assertEquals(TransformerErrorCode.TRANSFORMER_NAME_ERROR,
                assertThrows(DataXException.class,
                        () -> TransformerRegistry.registTransformer(new NamedTransformer("substr"), null, true))
                        .getErrorCode());
    }

    @Test
    @DisplayName("扩展 transformer 不能使用 dx_ 前缀")
    public void testExtensionNameMustNotStartWithDx() {
        assertEquals(TransformerErrorCode.TRANSFORMER_NAME_ERROR,
                assertThrows(DataXException.class,
                        () -> TransformerRegistry.registTransformer(new NamedTransformer("dx_ext"), null, false))
                        .getErrorCode());
    }

    @Test
    @DisplayName("同名 transformer 不能重复注册")
    public void testDuplicateRegistration() {
        TransformerRegistry.registTransformer(new NamedTransformer("ext_dup"), null, false);
        assertEquals(TransformerErrorCode.TRANSFORMER_DUPLICATE_ERROR,
                assertThrows(DataXException.class,
                        () -> TransformerRegistry.registTransformer(new NamedTransformer("ext_dup"), null, false))
                        .getErrorCode());
        assertFalse(TransformerRegistry.getTransformer("ext_dup").isNative());
    }

    private static class NamedTransformer extends Transformer {
        NamedTransformer(String name) {
            setTransformerName(name);
        }

        @Override
        public com.alibaba.datax.common.element.Record evaluate(
                com.alibaba.datax.common.element.Record record, Object... paras) {
            return record;
        }
    }
}