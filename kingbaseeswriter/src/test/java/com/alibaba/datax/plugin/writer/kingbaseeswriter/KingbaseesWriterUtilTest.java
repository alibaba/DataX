package com.alibaba.datax.plugin.writer.kingbaseeswriter;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * KingbaseesWriterUtil 占位符纯逻辑单测（不依赖数据库）。
 * 口径与 PostgresqlWriterUtil 的 #1733 / #1928 修复一致：
 * serial 族伪类型名映射、char 族防截断、混合大小写类型名加引号。
 */
public class KingbaseesWriterUtilTest {

    @Test
    @DisplayName("serial/bigserial/smallserial 伪类型名映射到底层真实类型")
    public void serialFamilyMapsToRealTypes() {
        assertEquals("?::int", KingbaseesWriterUtil.valueHolder("serial"));
        assertEquals("?::int8", KingbaseesWriterUtil.valueHolder("bigserial"));
        assertEquals("?::int2", KingbaseesWriterUtil.valueHolder("smallserial"));
        // 大小写不敏感
        assertEquals("?::int8", KingbaseesWriterUtil.valueHolder("BIGSERIAL"));
        assertEquals("?::int2", KingbaseesWriterUtil.valueHolder("SmallSerial"));
    }

    @Test
    @DisplayName("bit 与 char 族特殊处理：bit varying / varchar 防截断（#1928）")
    public void bitAndCharFamily() {
        assertEquals("?::bit varying", KingbaseesWriterUtil.valueHolder("bit"));
        assertEquals("?::varchar", KingbaseesWriterUtil.valueHolder("char"));
        assertEquals("?::varchar", KingbaseesWriterUtil.valueHolder("character"));
        assertEquals("?::varchar", KingbaseesWriterUtil.valueHolder("bpchar"));
    }

    @Test
    @DisplayName("常规小写类型名原样拼接，不加引号")
    public void simpleLowerTypeNamesUnchanged() {
        assertEquals("?::int4", KingbaseesWriterUtil.valueHolder("int4"));
        assertEquals("?::varchar", KingbaseesWriterUtil.valueHolder("varchar"));
        assertEquals("?::numeric", KingbaseesWriterUtil.valueHolder("numeric"));
        assertEquals("?::bool", KingbaseesWriterUtil.valueHolder("bool"));
        assertEquals("?::timestamp", KingbaseesWriterUtil.valueHolder("timestamp"));
        assertEquals("?::_my_type2$", KingbaseesWriterUtil.valueHolder("_my_type2$"));
    }

    @Test
    @DisplayName("混合大小写枚举类型名加引号（#1733）")
    public void mixedCaseEnumTypeQuoted() {
        assertEquals("?::\"UserStatus\"", KingbaseesWriterUtil.valueHolder("UserStatus"));
    }

    @Test
    @DisplayName("驱动已返回带引号形式时不重复加引号")
    public void alreadyQuotedNotDoubleQuoted() {
        assertEquals("?::\"UserStatus\"", KingbaseesWriterUtil.valueHolder("\"UserStatus\""));
        assertEquals("?::\"it_enum_app\".\"UserStatus\"",
                KingbaseesWriterUtil.valueHolder("\"it_enum_app\".\"UserStatus\""));
    }

    @Test
    @DisplayName("schema 限定类型名按段处理：小写段原样、混合大小写段加引号")
    public void schemaQualifiedSegments() {
        assertEquals("?::app.\"UserStatus\"", KingbaseesWriterUtil.valueHolder("app.UserStatus"));
        assertEquals("?::\"MySchema\".\"UserStatus\"",
                KingbaseesWriterUtil.valueHolder("MySchema.UserStatus"));
    }

    @Test
    @DisplayName("标识符内的双引号按 SQL 规则转义为两个双引号")
    public void embeddedQuoteEscaped() {
        assertEquals("?::\"weird\"\"type\"", KingbaseesWriterUtil.valueHolder("weird\"type"));
    }

    @Test
    @DisplayName("空类型名原样返回（不产生非法 SQL 片段）")
    public void emptyTypeNamePassthrough() {
        assertEquals("?::", KingbaseesWriterUtil.valueHolder(""));
        assertNull(KingbaseesWriterUtil.quoteTypeName(null));
    }
}
