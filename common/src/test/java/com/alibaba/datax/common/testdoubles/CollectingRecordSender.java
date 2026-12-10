package com.alibaba.datax.common.testdoubles;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;

import java.util.ArrayList;
import java.util.List;

/**
 * 收集 Reader 产出 Record 的 RecordSender（随 datax-common 的 test-jar 发布）。
 *
 * <p>Reader 集成测试的标准断言入口：把 {@code task.startRead(...)} 发出的记录收进内存，
 * 再用 {@link #getRecords()} / {@link #getRows()} 比对。不依赖 datax-core。</p>
 */
public final class CollectingRecordSender implements RecordSender {

    private final List<Record> records = new ArrayList<Record>();

    @Override
    public Record createRecord() {
        return new TestRecords.ListRecord();
    }

    @Override
    public void sendToWriter(Record record) {
        records.add(record);
    }

    @Override
    public void flush() {
        // 测试中无缓冲，直接忽略
    }

    @Override
    public void terminate() {
        // 测试中无需终止通知
    }

    @Override
    public void shutdown() {
        // 测试中无需释放资源
    }

    /** 收集到的原始 Record 列表（可继续按 Column 类型断言）。 */
    public List<Record> getRecords() {
        return records;
    }

    /** 收集到的记录按列转成字符串值，便于与期望表直接比对。 */
    public List<List<String>> getRows() {
        List<List<String>> rows = new ArrayList<List<String>>(records.size());
        for (Record record : records) {
            rows.add(TestRecords.asStrings(record));
        }
        return rows;
    }
}