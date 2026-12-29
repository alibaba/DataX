package com.alibaba.datax.plugin.rdbms.util;

import org.junit.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class DataBaseTypeSplitPkTest {

    private final List<String> columns = Arrays.asList("id", "orderId", "NORMAL_ID", "Order Number");

    @Test
    public void quotedOracleKeyMatchesMetadataExactly() {
        assertTrue(DataBaseType.Oracle.hasSplitPk(columns, "\"id\""));
        assertTrue(DataBaseType.Oracle.hasSplitPk(columns, "\"orderId\""));
        assertTrue(DataBaseType.Oracle.hasSplitPk(columns, "\"Order Number\""));
        assertTrue(DataBaseType.Oracle.hasSplitPk(columns, "\"NORMAL_ID\""));
        assertFalse(DataBaseType.Oracle.hasSplitPk(columns, "\"ID\""));
        assertFalse(DataBaseType.Oracle.hasSplitPk(columns, "\"orderid\""));
        assertFalse(DataBaseType.Oracle.hasSplitPk(columns, "\"missing\""));
    }

    @Test
    public void incompleteQuotesDoNotMatch() {
        assertFalse(DataBaseType.Oracle.hasSplitPk(columns, "\"id"));
        assertFalse(DataBaseType.Oracle.hasSplitPk(columns, "id\""));
        assertFalse(DataBaseType.Oracle.hasSplitPk(columns, "\""));
    }

    @Test
    public void unquotedKeysKeepCaseInsensitiveMatching() {
        assertTrue(DataBaseType.Oracle.hasSplitPk(columns, "normal_id"));
        assertTrue(DataBaseType.MySql.hasSplitPk(columns, "ORDERID"));
        assertFalse(DataBaseType.Oracle.hasSplitPk(columns, "missing"));
    }

    @Test
    public void otherReadersDoNotStripOracleQuotes() {
        assertFalse(DataBaseType.MySql.hasSplitPk(columns, "\"id\""));
        assertFalse(DataBaseType.PostgreSQL.hasSplitPk(columns, "\"orderId\""));
    }
}
