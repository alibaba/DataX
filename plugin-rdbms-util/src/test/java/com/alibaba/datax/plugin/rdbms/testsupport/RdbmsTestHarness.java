package com.alibaba.datax.plugin.rdbms.testsupport;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;

import java.util.ArrayList;
import java.util.List;

/**
 * CommonRdbmsReader / CommonRdbmsWriter 的 Job/Task 生命周期模板
 * （随 plugin-rdbms-util 的 test-jar 发布）。
 *
 * <p>封装「init → prepare → split → task 读写 → post → destroy」流水线，
 * 插件的集成测试只需准备「容器 + 建表 SQL + 期望数据」：</p>
 *
 * <pre>
 *   // 写入并保证无脏数据
 *   RdbmsTestHarness.write(DataBaseType.MySql, conf, records);
 *   // 单 slice 读取并保证无脏数据
 *   List&lt;Record&gt; rows = RdbmsTestHarness.read(DataBaseType.MySql, conf);
 * </pre>
 *
 * <p>注意：本模板面向 {@code CommonRdbmsReader}/{@code CommonRdbmsWriter} 直连路径。
 * 走插件自身 Job/Task 壳（如 PostgresqlWriter 的 upsert 门禁）或需要多 slice、
 * 自定义 collector 的用例，仍可直接使用底层类，或调用这里的可定制重载。</p>
 */
public final class RdbmsTestHarness {

    private RdbmsTestHarness() {
    }

    /**
     * 完整写入流水线：Job.init/prepare → split(1) → Task.init/prepare/startWrite → post/destroy。
     * 任何脏数据立即 AssertionError。
     */
    public static void write(DataBaseType type, Configuration jobConf, List<Record> records) {
        write(type, jobConf, records, TestCollectors.noDirty());
    }

    /** 同 {@link #write(DataBaseType, Configuration, List)}，collector 可定制（如 counting）。 */
    public static void write(DataBaseType type, Configuration jobConf, List<Record> records,
                             TaskPluginCollector collector) {
        CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(type);
        job.init(jobConf);
        job.prepare(jobConf);

        List<Configuration> slices = job.split(jobConf, 1);
        if (slices.size() != 1) {
            throw new AssertionError("单表写入应当只切分出一个 Task，实际 " + slices.size());
        }
        Configuration slice = slices.get(0);

        CommonRdbmsWriter.Task task = new CommonRdbmsWriter.Task(type);
        task.init(slice);
        task.prepare(slice);
        try {
            task.startWrite(TestRecords.receiver(records), slice, collector);
        } finally {
            task.post(slice);
            task.destroy(slice);
            job.post(jobConf);
            job.destroy(jobConf);
        }
    }

    /**
     * 多表写入流水线：每个 slice 都写入同一组 records（preSql 顺序等用例需要）。
     *
     * @param expectedSlices 期望切分数（Writer 按表数切分，与 adviceNumber 无关，可强断言）
     */
    public static void writeAllSlices(DataBaseType type, Configuration jobConf,
                                      int expectedSlices, List<Record> records) {
        CommonRdbmsWriter.Job job = new CommonRdbmsWriter.Job(type);
        job.init(jobConf);
        job.prepare(jobConf);
        List<Configuration> slices = job.split(jobConf, expectedSlices);
        if (slices.size() != expectedSlices) {
            throw new AssertionError("切分数应与表数一致，期望 " + expectedSlices + " 实际 " + slices.size());
        }
        for (Configuration slice : slices) {
            CommonRdbmsWriter.Task task = new CommonRdbmsWriter.Task(type);
            task.init(slice);
            task.prepare(slice);
            try {
                task.startWrite(TestRecords.receiver(records), slice, TestCollectors.noDirty());
            } finally {
                task.post(slice);
                task.destroy(slice);
            }
        }
        job.post(jobConf);
        job.destroy(jobConf);
    }

    /**
     * 完整读取流水线：Job.init → split → 逐 slice Task.init/startRead/post/destroy → Job.post/destroy。
     * 任何脏数据立即 AssertionError；fetchSize 固定 1000 与既有用例一致。
     *
     * <p>适用于<b>不带 splitPk</b> 的单 slice 读取。带 splitPk 的 reader 实际切片数
     * 可远超 adviceNumber（ReaderSplitUtil 的 splitFactor 放大），切分数不可预知，
     * 此类用例请仿照 DorisReaderIntegrationTest 手写 split 循环并断言「并集不重不漏」。</p>
     */
    public static List<Record> read(DataBaseType type, Configuration jobConf) {
        return read(type, jobConf, 1, 1000);
    }

    /**
     * 读取流水线，指定并发建议数与 fetchSize。
     *
     * @param adviceNumber 传给 Job#split 的并发建议数；不带 splitPk 时切片数等于此值，
     *                     带 splitPk 时实际切片数可能更大（全部读取并合并，不做切分数断言）
     */
    public static List<Record> read(DataBaseType type, Configuration jobConf,
                                    int adviceNumber, int fetchSize) {
        CommonRdbmsReader.Job job = new CommonRdbmsReader.Job(type);
        job.init(jobConf);
        List<Configuration> slices = job.split(jobConf, adviceNumber);
        if (slices.isEmpty()) {
            throw new AssertionError("split 结果不应为空");
        }
        // 不带 splitPk 时切片数应等于 adviceNumber；带 splitPk 时切片数由切分策略决定，不强断
        boolean hasSplitPk = jobConf.getString(com.alibaba.datax.plugin.rdbms.reader.Key.SPLIT_PK) != null
                && !jobConf.getString(com.alibaba.datax.plugin.rdbms.reader.Key.SPLIT_PK).trim().isEmpty();
        if (!hasSplitPk && slices.size() != adviceNumber) {
            throw new AssertionError("未配置 splitPk 时切片数应等于 adviceNumber，期望 "
                    + adviceNumber + " 实际 " + slices.size());
        }

        List<Record> records = new ArrayList<Record>();
        try {
            int taskId = 0;
            for (Configuration slice : slices) {
                CommonRdbmsReader.Task task = new CommonRdbmsReader.Task(type, 0, taskId++);
                task.init(slice);
                CollectingRecordSender sender = new CollectingRecordSender();
                try {
                    task.startRead(slice, sender, TestCollectors.noDirty(), fetchSize);
                } finally {
                    task.post(slice);
                    task.destroy(slice);
                }
                records.addAll(sender.getRecords());
            }
        } finally {
            // 与 write 对齐：今天 Reader.Job.post/destroy 是 no-op，
            // 但模板被复制到 post 有实义的 reader 时不能漏清理
            job.post(jobConf);
            job.destroy(jobConf);
        }
        return records;
    }
}