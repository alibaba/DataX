package com.alibaba.datax.plugin.writer.hdfswriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.SettableHiveDecimalObjectInspector;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * DECIMAL 写入的核心约束：不能经过 double，且必须按声明的精度落盘。
 *
 * <p>用例里的数值取自 issue #2211：{@code 99999999999999.99} 经 double 会变成
 * {@code 99999999999999.98}。
 */
public class DecimalTypeSupportTest {

    private static final String ISSUE_VALUE = "99999999999999.99";

    private static Configuration column(String name, String type) {
        Configuration c = Configuration.newDefault();
        c.set("name", name);
        c.set("type", type);
        return c;
    }

    private static List<Configuration> oneColumn(String name, String type) {
        List<Configuration> columns = new ArrayList<Configuration>();
        columns.add(column(name, type));
        return columns;
    }

    private static TaskPluginCollector silentCollector() {
        return new TaskPluginCollector() {
            @Override
            public void collectDirtyRecord(Record record, Throwable throwable, String message) {
            }

            @Override
            public void collectMessage(String key, String value) {
            }
        };
    }

    @Test
    public void isDecimalTypeRecognizesCommonSpellings() {
        Assert.assertTrue(DecimalTypeSupport.isDecimalType("DECIMAL"));
        Assert.assertTrue(DecimalTypeSupport.isDecimalType("decimal(17,2)"));
        Assert.assertTrue(DecimalTypeSupport.isDecimalType("  DECIMAL(20, 4) "));
        Assert.assertFalse(DecimalTypeSupport.isDecimalType("DOUBLE"));
        Assert.assertFalse(DecimalTypeSupport.isDecimalType("STRING"));
        Assert.assertFalse(DecimalTypeSupport.isDecimalType(null));
    }

    @Test
    public void parseDecimalInfoReadsPrecisionAndScale() {
        DecimalTypeSupport.DecimalInfo info = DecimalTypeSupport.parseDecimalInfo("DECIMAL(17,2)", "c");
        Assert.assertEquals(17, info.getPrecision());
        Assert.assertEquals(2, info.getScale());

        DecimalTypeSupport.DecimalInfo spaced = DecimalTypeSupport.parseDecimalInfo("decimal(20, 4)", "c");
        Assert.assertEquals(20, spaced.getPrecision());
        Assert.assertEquals(4, spaced.getScale());
    }

    @Test
    public void parseDecimalInfoRejectsBareDecimal() {
        // 裸 DECIMAL 无法推断精度，必须报错而不是悄悄用一个默认值
        try {
            DecimalTypeSupport.parseDecimalInfo("DECIMAL", "c");
            Assert.fail("裸 DECIMAL 应当被拒绝");
        } catch (DataXException expected) {
            Assert.assertTrue(expected.getMessage().contains("c"));
        }
    }

    @Test
    public void parseDecimalInfoRejectsIllegalPrecisionScale() {
        for (String type : Arrays.asList("DECIMAL(39,2)", "DECIMAL(0,0)", "DECIMAL(17,18)",
                "DECIMAL(17,-1)", "DECIMAL(abc,2)")) {
            try {
                DecimalTypeSupport.parseDecimalInfo(type, "c");
                Assert.fail("应当拒绝非法类型: " + type);
            } catch (DataXException expected) {
                // 期望
            }
        }
    }

    /**
     * 核心回归：issue #2211 的数值必须无损。
     * 对照组证明走 asDouble 会丢精度，这正是修复前的行为。
     */
    @Test
    public void toHiveDecimalKeepsIssueValueExact() {
        Column column = new DoubleColumn(ISSUE_VALUE);
        DecimalTypeSupport.DecimalInfo info = DecimalTypeSupport.parseDecimalInfo("DECIMAL(17,2)", "c");

        // 对照：修复前的路径 asDouble() 已经失真
        Assert.assertEquals("99999999999999.98",
                new BigDecimal(String.valueOf(column.asDouble())).toPlainString());

        HiveDecimal actual = DecimalTypeSupport.toHiveDecimal(column, info);
        Assert.assertEquals(ISSUE_VALUE, actual.toFormatString(2));
    }

    @Test
    public void toHiveDecimalHandlesLargePrecisionValue() {
        // 30 位整数，DECIMAL(38,0) 可以精确表示；double 完全无法表达
        String raw = "123456789012345678901234567890";
        HiveDecimal actual = DecimalTypeSupport.toHiveDecimal(
                new StringColumn(raw), DecimalTypeSupport.parseDecimalInfo("DECIMAL(38,0)", "c"));
        Assert.assertEquals(raw, actual.toFormatString(0));
    }

    @Test
    public void toHiveDecimalRoundsFractionToScale() {
        HiveDecimal actual = DecimalTypeSupport.toHiveDecimal(
                new StringColumn("1.235"), DecimalTypeSupport.parseDecimalInfo("DECIMAL(10,2)", "c"));
        Assert.assertEquals("1.24", actual.toFormatString(2));
    }

    @Test
    public void toHiveDecimalRejectsIntegerOverflow() {
        // ORC 对超范围值会静默写成 null，必须在这里提前拦住
        try {
            DecimalTypeSupport.toHiveDecimal(
                    new StringColumn("999999999999999999"), DecimalTypeSupport.parseDecimalInfo("DECIMAL(17,2)", "c"));
            Assert.fail("整数位溢出应当被拒绝");
        } catch (IllegalArgumentException expected) {
            Assert.assertTrue(expected.getMessage().contains("DECIMAL(17,2)"));
        }
    }

    @Test
    public void toHiveDecimalPassesThroughNull() {
        Assert.assertNull(DecimalTypeSupport.toHiveDecimal(
                new StringColumn(null), DecimalTypeSupport.parseDecimalInfo("DECIMAL(17,2)", "c")));
    }

    /**
     * ORC 侧的 inspector 必须跟随声明的精度。
     * 用反射 inspector 会把 HiveDecimal 当成 decimal(38,18)，整数位只剩 20 位。
     */
    @Test
    public void columnTypeInspectorKeepsDeclaredPrecisionAndScale() {
        ObjectInspector inspector = new HdfsHelper()
                .getColumnTypeInspectors(oneColumn("amount", "DECIMAL(17,2)")).get(0);

        Assert.assertTrue(inspector instanceof SettableHiveDecimalObjectInspector);
        Assert.assertEquals("decimal(17,2)", inspector.getTypeName());
    }

    @Test
    public void columnTypeInspectorRejectsBareDecimal() {
        try {
            new HdfsHelper().getColumnTypeInspectors(oneColumn("amount", "DECIMAL"));
            Assert.fail("裸 DECIMAL 应当被拒绝");
        } catch (DataXException expected) {
            // 期望
        }
    }

    /** Hive DDL 里常见的带长度 VARCHAR(100) 不应再因为 valueOf 失败而报错。 */
    @Test
    public void columnTypeInspectorAcceptsVarcharWithLength() {
        ObjectInspector inspector = new HdfsHelper()
                .getColumnTypeInspectors(oneColumn("name", "VARCHAR(100)")).get(0);
        Assert.assertEquals("string", inspector.getTypeName());
    }

    /** 写 TEXT 文件时 DECIMAL 列同样不能经 double。 */
    @Test
    public void transportOneRecordKeepsDecimalExactForTextOutput() {
        Record record = new ListRecord();
        record.addColumn(new DoubleColumn(ISSUE_VALUE));

        MutablePair<List<Object>, Boolean> result = new HdfsHelper()
                .transportOneRecord(record, oneColumn("amount", "DECIMAL(17,2)"), silentCollector());

        Assert.assertFalse(result.getRight());
        Assert.assertEquals(ISSUE_VALUE, result.getLeft().get(0).toString());
    }

    /** 整数位溢出必须变成脏数据，而不是让 ORC 静默写 null。 */
    @Test
    public void transportOneRecordMarksOverflowAsDirty() {
        Record record = new ListRecord();
        record.addColumn(new StringColumn("999999999999999999"));

        MutablePair<List<Object>, Boolean> result = new HdfsHelper()
                .transportOneRecord(record, oneColumn("amount", "DECIMAL(17,2)"), silentCollector());

        Assert.assertTrue("溢出应当被记为脏数据", result.getRight());
    }

    @Test
    public void parquetSchemaUsesDeclaredDecimalPrecision() {
        String schema = HdfsHelper.generateParquetSchemaFromColumnAndType(oneColumn("amount", "DECIMAL(17,2)"));
        // fixed_len_byte_array(8) amount (DECIMAL(17,2));
        Assert.assertTrue("实际 schema: " + schema, schema.contains("fixed_len_byte_array(8)"));
        Assert.assertTrue("实际 schema: " + schema, schema.contains("DECIMAL(17,2)"));
    }

    /** 最小 Record 实现，避免为一个纯逻辑用例引入 core 模块依赖。 */
    private static final class ListRecord implements Record {
        private final List<Column> columns = new ArrayList<Column>();
        private Map<String, String> meta;

        @Override
        public void addColumn(Column column) {
            columns.add(column);
        }

        @Override
        public void setColumn(int i, Column column) {
            columns.set(i, column);
        }

        @Override
        public Column getColumn(int i) {
            return columns.get(i);
        }

        @Override
        public int getColumnNumber() {
            return columns.size();
        }

        @Override
        public int getByteSize() {
            return 0;
        }

        @Override
        public int getMemorySize() {
            return 0;
        }

        @Override
        public void setMeta(Map<String, String> meta) {
            this.meta = meta;
        }

        @Override
        public Map<String, String> getMeta() {
            return meta;
        }
    }
}
