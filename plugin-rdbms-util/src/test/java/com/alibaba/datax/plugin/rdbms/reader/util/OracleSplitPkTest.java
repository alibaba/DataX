package com.alibaba.datax.plugin.rdbms.reader.util;

import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;

import static com.alibaba.datax.plugin.rdbms.reader.util.OriginalConfPretreatmentUtil.hasSplitPk;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class OracleSplitPkTest {
    private final List<String> columns = Arrays.asList("id", "orderNo");

    @Test
    public void quotedOracleNamesMatchJdbcMetadataExactly() {
        assertTrue(hasSplitPk(DataBaseType.Oracle, columns, "\"id\""));
        assertTrue(hasSplitPk(DataBaseType.Oracle, columns, "\"orderNo\""));
        assertFalse(hasSplitPk(DataBaseType.Oracle, columns, "\"ORDERNO\""));
        assertFalse(hasSplitPk(DataBaseType.Oracle, columns, "\"missing\""));
    }

    @Test
    public void otherNamesKeepExistingMatchingRules() {
        assertTrue(hasSplitPk(DataBaseType.Oracle, columns, "ID"));
        assertFalse(hasSplitPk(DataBaseType.Oracle, columns, "\"id"));
        assertFalse(hasSplitPk(DataBaseType.MySql, columns, "\"id\""));
    }
}
