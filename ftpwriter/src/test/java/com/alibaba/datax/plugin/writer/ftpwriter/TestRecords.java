package com.alibaba.datax.plugin.writer.ftpwriter;

import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 集成测试用的最小化数据载体。
 *
 * <p>这里刻意不引入 datax-core：Writer 插件只需要 {@code common} 模块里的
 * {@link Record}/{@link RecordReceiver} 接口，自己实现一个内存实现即可，
 * 避免把整个 DataX 引擎拉进插件的测试类路径。</p>
 */
public final class TestRecords {

    private TestRecords() {
    }

    /**
     * 构造一行覆盖 DataX 五种内部类型的数据，用于验证类型到文本的序列化。
     */
    public static Record typedRow(long id, String name, double score, boolean enabled, String date) {
        Record record = new ListRecord();
        record.addColumn(new LongColumn(id));
        record.addColumn(new StringColumn(name));
        record.addColumn(new DoubleColumn(score));
        record.addColumn(new BoolColumn(enabled));
        record.addColumn(new DateColumn(java.sql.Date.valueOf(date)));
        return record;
    }

    /**
     * 按顺序向 Writer 提供内存中的 Record，耗尽后返回 null 以结束写入。
     */
    public static final class ListRecordReceiver implements RecordReceiver {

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
     * 严格收集器：任何一条记录被判为脏数据都立即失败，
     * 避免出现「数据没写进去但测试仍然通过」的假绿。
     */
    public static final class FailingTaskPluginCollector extends TaskPluginCollector {
        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
            throw new AssertionError("写入出现脏数据: " + dirtyRecord + " | " + errorMessage, t);
        }

        @Override
        public void collectMessage(String key, String value) {
            // 集成测试不关心自定义消息
        }
    }

    /**
     * 最小化的 Record 实现。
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