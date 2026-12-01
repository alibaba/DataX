package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class TransformerLengthTest {

    private static final String VALUE = "dataxTest";

    private DefaultRecord record() {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn(VALUE));
        return record;
    }

    /**
     * length 为 Integer.MAX_VALUE 时，startIndex + length 若在 int 域内相加会溢出为负数，
     * 修复后应与"长度超出则截到末尾"的语义一致。
     */
    @Test
    public void substrClipsLargeLengthToStringEnd() {
        DefaultRecord record = record();
        new SubstrTransformer().evaluate(record, 0, "5", String.valueOf(Integer.MAX_VALUE));
        assertEquals("Test", record.getColumn(0).asString());
    }

    @Test
    public void replaceClipsLargeLengthToStringEnd() {
        DefaultRecord record = record();
        new ReplaceTransformer().evaluate(record, 0, "5", String.valueOf(Integer.MAX_VALUE), "****");
        assertEquals("datax****", record.getColumn(0).asString());
    }

    /**
     * 文档 transformer/doc/transformer.md 中的用例，作为行为护栏：
     * 不允许被改成"一律截到末尾"。
     */
    @Test
    public void substrMatchesDocumentedExamples() {
        DefaultRecord record = record();
        new SubstrTransformer().evaluate(record, 0, "2", "5");
        assertEquals("taxTe", record.getColumn(0).asString());

        DefaultRecord record2 = record();
        new SubstrTransformer().evaluate(record2, 0, "5", "10");
        assertEquals("Test", record2.getColumn(0).asString());
    }

    @Test
    public void replaceMatchesDocumentedExamples() {
        DefaultRecord record = record();
        new ReplaceTransformer().evaluate(record, 0, "2", "4", "****");
        assertEquals("da****est", record.getColumn(0).asString());

        DefaultRecord record2 = record();
        new ReplaceTransformer().evaluate(record2, 0, "5", "10", "****");
        assertEquals("datax****", record2.getColumn(0).asString());
    }

    /**
     * 边界：startIndex 恰好等于字符串长度，结果为空串。
     */
    @Test
    public void substrAtStringEndReturnsEmpty() {
        DefaultRecord record = record();
        new SubstrTransformer().evaluate(record, 0, String.valueOf(VALUE.length()), "1");
        assertEquals("", record.getColumn(0).asString());
    }

    @Test
    public void replaceAtStringEndAppendsReplacement() {
        DefaultRecord record = record();
        new ReplaceTransformer().evaluate(record, 0, String.valueOf(VALUE.length()), "1", "****");
        assertEquals("dataxTest****", record.getColumn(0).asString());
    }
}
