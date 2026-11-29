package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class TransformerLengthTest {
    @Test
    public void substrClipsLargeLengthToStringEnd() {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn("dataxTest"));

        new SubstrTransformer().evaluate(record, 0, "5", String.valueOf(Integer.MAX_VALUE));

        assertEquals("Test", record.getColumn(0).asString());
    }

    @Test
    public void replaceClipsLargeLengthToStringEnd() {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn("dataxTest"));

        new ReplaceTransformer().evaluate(record, 0, "5", String.valueOf(Integer.MAX_VALUE), "****");

        assertEquals("datax****", record.getColumn(0).asString());
    }
}
