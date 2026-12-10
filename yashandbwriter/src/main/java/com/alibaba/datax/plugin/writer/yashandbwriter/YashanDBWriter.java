package com.alibaba.datax.plugin.writer.yashandbwriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.alibaba.datax.plugin.rdbms.writer.Key;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;

public class YashanDBWriter extends Writer {
    private static final DataBaseType DATABASE_TYPE = DataBaseType.YashanDB;

    // writeMode 可选值：insert(默认，与历史行为一致)、upsert(MERGE INTO 冲突更新)
    public static final String WRITE_MODE_INSERT = "insert";
    public static final String WRITE_MODE_UPSERT = "upsert";

    // upsert 时冲突更新的列，可选；缺省更新全部非匹配列
    public static final String UPDATE_COLUMNS = "updateColumns";

    public static class Job extends Writer.Job {
        private Configuration originalConfig = null;
        private CommonRdbmsWriter.Job commonRdbmsWriterJob;

        public void preCheck() {
            this.init();
            this.commonRdbmsWriterJob.writerPreCheck(this.originalConfig, DATABASE_TYPE);
        }

        @Override
        public void init() {
            this.originalConfig = super.getPluginJobConf();

            String writeMode = this.originalConfig.getString(Key.WRITE_MODE);
            if (null == writeMode) {
                writeMode = WRITE_MODE_INSERT;
            } else {
                writeMode = writeMode.trim().toLowerCase();
            }

            if (!WRITE_MODE_INSERT.equals(writeMode)
                    && !WRITE_MODE_UPSERT.equals(writeMode)) {
                throw DataXException
                        .asDataXException(
                                DBUtilErrorCode.CONF_ERROR,
                                String.format(
                                        "写入模式(writeMode)配置有误. YashanDB仅支持 writeMode 为 insert(默认) 或 upsert, 不支持: %s. 请检查您的配置并作出修改",
                                        writeMode));
            }

            if (WRITE_MODE_UPSERT.equals(writeMode)) {
                YashanDBWriterUtil.validateUpsertConf(this.originalConfig);
                // 公共预处理链路只识别 insert/replace/update；这里按 insert 完成预处理，
                // upsert 的真实 SQL 模板由 Task 阶段生成（见 YashanDBWriterTask.calcWriteRecordSql）。
                String realWriteMode = writeMode;
                try {
                    this.originalConfig.set(Key.WRITE_MODE, WRITE_MODE_INSERT);
                    initCommonRdbmsWriter();
                } finally {
                    this.originalConfig.set(Key.WRITE_MODE, realWriteMode);
                }
                // column 配置为 * 时，预处理展开为真实列后再复核子集约束
                YashanDBWriterUtil.validateUpsertConf(this.originalConfig);
                return;
            }

            initCommonRdbmsWriter();
        }

        private void initCommonRdbmsWriter() {
            this.commonRdbmsWriterJob = new CommonRdbmsWriter.Job(DATABASE_TYPE);
            this.commonRdbmsWriterJob.init(this.originalConfig);
        }

        @Override
        public void prepare() {
            this.commonRdbmsWriterJob.prepare(this.originalConfig);
        }

        @Override
        public List<Configuration> split(int mandatoryNumber) {
            return this.commonRdbmsWriterJob.split(this.originalConfig,
                    mandatoryNumber);
        }

        @Override
        public void post() {
            this.commonRdbmsWriterJob.post(this.originalConfig);
        }

        @Override
        public void destroy() {
            this.commonRdbmsWriterJob.destroy(this.originalConfig);
        }

    }

    public static class Task extends Writer.Task {
        private Configuration writerSliceConfig;
        private CommonRdbmsWriter.Task commonRdbmsWriterTask;

        @Override
        public void init() {
            this.writerSliceConfig = super.getPluginJobConf();
            this.commonRdbmsWriterTask = new YashanDBWriterTask(this.writerSliceConfig);
            this.commonRdbmsWriterTask.init(this.writerSliceConfig);
        }

        @Override
        public void prepare() {
            this.commonRdbmsWriterTask.prepare(this.writerSliceConfig);
        }

        public void startWrite(RecordReceiver recordReceiver) {
            this.commonRdbmsWriterTask.startWrite(recordReceiver,
                    this.writerSliceConfig, super.getTaskPluginCollector());
        }

        @Override
        public void post() {
            this.commonRdbmsWriterTask.post(this.writerSliceConfig);
        }

        @Override
        public void destroy() {
            this.commonRdbmsWriterTask.destroy(this.writerSliceConfig);
        }

    }

    // insert(含缺省)完全走公共路径，upsert 在公共路径之外生成 MERGE INTO 语句
    static class YashanDBWriterTask extends CommonRdbmsWriter.Task {
        private final Configuration writerSliceConfig;

        YashanDBWriterTask(Configuration writerSliceConfig) {
            super(DATABASE_TYPE);
            this.writerSliceConfig = writerSliceConfig;
        }

        @Override
        protected void calcWriteRecordSql() {
            String mode = StringUtils.trim(writeMode);
            if (!WRITE_MODE_UPSERT.equalsIgnoreCase(mode)) {
                // insert(含缺省)走原有公共路径，行为保持不变
                super.calcWriteRecordSql();
                return;
            }

            List<String> valueHolders = new ArrayList<String>(columnNumber);
            for (int i = 0; i < columns.size(); i++) {
                valueHolders.add(calcValueHolder(resultSetMetaData.getRight().get(i)));
            }

            List<String> onConflictColumns = this.writerSliceConfig.getList(Key.ONCONFLICT_COLUMN, String.class);
            List<String> updateColumns = this.writerSliceConfig.getList(UPDATE_COLUMNS, String.class);

            INSERT_OR_REPLACE_TEMPLATE = YashanDBWriterUtil.buildUpsertTemplate(
                    columns, valueHolders, onConflictColumns, updateColumns);
            writeRecordSql = String.format(INSERT_OR_REPLACE_TEMPLATE, table);
            LOG.info("YashanDBWriter write data [{}], writeMode: {}", writeRecordSql, mode);
        }
    }

}
