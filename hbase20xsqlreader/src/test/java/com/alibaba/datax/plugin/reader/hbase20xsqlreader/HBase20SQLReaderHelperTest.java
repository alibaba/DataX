package com.alibaba.datax.plugin.reader.hbase20xsqlreader;

import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;

public class HBase20SQLReaderHelperTest {
    @Test
    public void escapesGeneratedBackslashOnBothSidesOfSplit() {
        List<String> ranges = HBase20SQLReaderHelper.splitStringRange("AZ", "A^", 2, "ID");
        assertEquals(2, ranges.size());
        assertEquals("('AZ' <= ID AND ID < 'A\\\\')", ranges.get(0).trim());
        assertEquals("('A\\\\' <= ID AND ID <= 'A^')", ranges.get(1).trim());
    }

    @Test
    public void escapesQuotesAndBackslashesInOriginalBounds() {
        List<String> ranges = HBase20SQLReaderHelper.splitStringRange("A'B", "C\\n", 1, "ID");
        assertEquals("('A''B' <= ID AND ID <= 'C\\\\n')", ranges.get(0).trim());
    }
}
