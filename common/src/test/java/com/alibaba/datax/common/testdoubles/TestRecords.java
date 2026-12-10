package com.alibaba.datax.common.testdoubles;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.BytesColumn;
import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;

/**
 * 集成测试统一的数据载体与造数入口（随 datax-common 的 test-jar 发布）。
 *
 * <p>插件测试只依赖 {@code common} 的接口即可完成造数、喂数与断言，
 * 无需引入 datax-core 或自行实现内存 Record/Receiver。</p>
 *
 * <p>用法示例：</p>
 * <pre>
 *   Record row = TestRecords.row(1L, "Alice", 95.5d, true, java.sql.Date.valueOf("2024-01-15"));
 *   task.startWrite(TestRecords.receiver(rows), slice, TestCollectors.noDirty());
 * </pre>
 */
public final class TestRecords {

    private TestRecords() {
    }

    /** 新建一条空记录，调用方自行 addColumn。 */
    public static Record record() {
        return new ListRecord();
    }

    /**
     * 按值的运行时类型自动选择 Column 实现，快速造一行数据。
     *
     * <p>支持：null（空 StringColumn）、Long/Integer/Short/Byte（LongColumn）、
     * Double/Float/BigDecimal（DoubleColumn）、Boolean（BoolColumn）、
     * String（StringColumn）、byte[]（BytesColumn）、
     * java.sql.Date/Time/Timestamp 与 java.util.Date（DateColumn）。</p>
     */
    public static Record row(Object... values) {
        Record record = new ListRecord();
        for (Object value : values) {
            record.addColumn(column(value));
        }
        return record;
    }

    /**
     * 构造一行覆盖 DataX 五种内部类型的数据（Long/String/Double/Bool/Date），
     * 用于验证类型序列化/落库往返。date 形如 {@code 2024-01-15}。
     */
    public static Record typedRow(long id, String name, double score, boolean enabled, String date) {
        return row(id, name, score, enabled, java.sql.Date.valueOf(date));
    }

    /** 按值的运行时类型包装成对应的 Column，规则同 {@link #row(Object...)}。 */
    public static Column column(Object value) {
        if (value == null) {
            return new StringColumn((String) null);
        }
        if (value instanceof Column) {
            return (Column) value;
        }
        if (value instanceof Long || value instanceof Integer
                || value instanceof Short || value instanceof Byte) {
            return new LongColumn(((Number) value).longValue());
        }
        if (value instanceof Double || value instanceof Float) {
            return new DoubleColumn(((Number) value).doubleValue());
        }
        if (value instanceof BigDecimal) {
            return new DoubleColumn((BigDecimal) value);
        }
        if (value instanceof Boolean) {
            return new BoolColumn((Boolean) value);
        }
        if (value instanceof String) {
            return new StringColumn((String) value);
        }
        if (value instanceof byte[]) {
            return new BytesColumn((byte[]) value);
        }
        if (value instanceof java.sql.Timestamp) {
            return new DateColumn((java.sql.Timestamp) value);
        }
        if (value instanceof java.sql.Date) {
            return new DateColumn((java.sql.Date) value);
        }
        if (value instanceof java.sql.Time) {
            return new DateColumn((java.sql.Time) value);
        }
        if (value instanceof Date) {
            return new DateColumn((Date) value);
        }
        throw new IllegalArgumentException("不支持的造数类型: " + value.getClass().getName()
                + "，请自行构造 Column 后传入");
    }

    /** 按顺序向 Writer 提供内存中的 Record，耗尽后返回 null 以结束写入。 */
    public static ListRecordReceiver receiver(List<Record> records) {
        return new ListRecordReceiver(records);
    }

    /** {@link #receiver(List)} 的数组便捷版。 */
    public static ListRecordReceiver receiver(Record... records) {
        List<Record> list = new ArrayList<Record>(records.length);
        for (Record record : records) {
            list.add(record);
        }
        return new ListRecordReceiver(list);
    }

    /** 把记录按列转成字符串值列表，便于与期望值直接比对。 */
    public static List<String> asStrings(Record record) {
        List<String> row = new ArrayList<String>(record.getColumnNumber());
        for (int i = 0; i < record.getColumnNumber(); i++) {
            Column column = record.getColumn(i);
            row.add(column == null ? null : column.asString());
        }
        return row;
    }

    /**
     * 按顺序向 Writer 提供内存中的 Record，耗尽后返回 null 以结束写入。
     */
    public static final class ListRecordReceiver
            implements com.alibaba.datax.common.plugin.RecordReceiver {

        private final List<Record> records;
        private int index;

        public ListRecordReceiver(List<Record> records) {
            this.records = records;
        }

        @Override
        public Record getFromReader() {
            if (index >= records.size()) {
                return null;
            }
            return records.get(index++);
        }

        @Override
        public void shutdown() {
            // 测试中无需释放资源
        }
    }

    /**
     * 最小化的 Record 内存实现，不引入 datax-core 依赖。语义与 core 的 DefaultRecord 对齐：
     * setColumn 自动补位、越界 getColumn 返回 null。已知差异（测试场景不影响）：
     * 负索引 setColumn 抛 IndexOutOfBoundsException（DefaultRecord 抛 DataXException）；
     * memorySize 直接等于 byteSize（DefaultRecord 另有对象头估算）。
     */
    public static final class ListRecord implements Record {

        private final List<Column> columns = new ArrayList<Column>();
        private Map<String, String> meta;

        @Override
        public void addColumn(Column column) {
            columns.add(column);
        }

        @Override
        public void setColumn(int i, Column column) {
            while (columns.size() <= i) {
                columns.add(null);
            }
            columns.set(i, column);
        }

        @Override
        public Column getColumn(int i) {
            if (i < 0 || i >= columns.size()) {
                return null;
            }
            return columns.get(i);
        }

        @Override
        public String toString() {
            return columns.toString();
        }

        @Override
        public int getColumnNumber() {
            return columns.size();
        }

        @Override
        public int getByteSize() {
            int byteSize = 0;
            for (Column column : columns) {
                if (column != null) {
                    byteSize += column.getByteSize();
                }
            }
            return byteSize;
        }

        @Override
        public int getMemorySize() {
            return getByteSize();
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