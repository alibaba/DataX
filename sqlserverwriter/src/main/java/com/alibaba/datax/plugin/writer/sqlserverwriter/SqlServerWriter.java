package com.alibaba.datax.plugin.writer.sqlserverwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.alibaba.datax.plugin.rdbms.writer.Key;
import com.alibaba.datax.common.util.DriverLoader;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

public class SqlServerWriter extends Writer {
    private static final DataBaseType DATABASE_TYPE = DataBaseType.SQLServer;

    // writeMode 可选值：缺省(历史行为，insert)、insert、upsert(MERGE INTO 冲突处理)
    public static final String WRITE_MODE_INSERT = "insert";
    public static final String WRITE_MODE_UPSERT = "upsert";

    // upsert 冲突处理策略（必填）：replace(冲突时更新)、ignore(冲突时忽略)
    public static final String CONFLICT_MODE = "conflictMode";
    public static final String CONFLICT_MODE_REPLACE = "replace";
    public static final String CONFLICT_MODE_IGNORE = "ignore";

    public static class Job extends Writer.Job {
        private Configuration originalConfig = null;
        private CommonRdbmsWriter.Job commonRdbmsWriterJob;

        @Override
        public void init() {
            this.originalConfig = super.getPluginJobConf();
            DriverLoader.loadDriver(this.originalConfig, "sqlserver", "writer");

            String writeMode = this.originalConfig.getString(Key.WRITE_MODE);
            if (null == writeMode) {
                // 历史行为：未配置 writeMode 时按 insert 写入
                initCommonRdbmsWriter();
                return;
            }

            String mode = writeMode.trim().toLowerCase();
            if (WRITE_MODE_INSERT.equals(mode)) {
                initCommonRdbmsWriter();
                return;
            }
            if (!WRITE_MODE_UPSERT.equals(mode)) {
                throw DataXException
                        .asDataXException(
                                DBUtilErrorCode.CONF_ERROR,
                                String.format(
                                        "写入模式(writeMode)配置有误. SQL Server 仅支持 writeMode 为 insert(默认) 或 upsert, 不支持: %s. 请检查您的配置并作出修改",
                                        writeMode));
            }

            SqlServerWriterUtil.validateUpsertConf(this.originalConfig);
            // 公共预处理链路只识别 insert/replace/update；这里按 insert 完成预处理，
            // upsert 的真实 SQL 模板由 Task 阶段生成（见 SqlServerWriterTask.calcWriteRecordSql）。
            this.originalConfig.set(Key.WRITE_MODE, WRITE_MODE_INSERT);
            try {
                initCommonRdbmsWriter();
            } finally {
                this.originalConfig.set(Key.WRITE_MODE, WRITE_MODE_UPSERT);
            }
            // column 配置为 * 时，预处理展开为真实列后再复核子集约束
            SqlServerWriterUtil.validateUpsertConf(this.originalConfig);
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
            DriverLoader.loadDriver(this.writerSliceConfig, "sqlserver", "writer");
            this.commonRdbmsWriterTask = new SqlServerWriterTask(this.writerSliceConfig);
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

    // 包级可见以便单元测试；insert(含缺省)完全走公共路径，upsert 在公共路径之外生成 MERGE INTO 语句
    static class SqlServerWriterTask extends CommonRdbmsWriter.Task {
        private final Configuration writerSliceConfig;

        SqlServerWriterTask(Configuration writerSliceConfig) {
            super(DATABASE_TYPE);
            this.writerSliceConfig = writerSliceConfig;
        }

        @Override
        protected PreparedStatement fillPreparedStatementColumnType(PreparedStatement ps, int columnIndex,
                int columnSqltype, String typeName, Column column) throws SQLException {
            if (columnSqltype == Types.DECIMAL || columnSqltype == Types.NUMERIC) {
                String value = column.asString();
                if (value != null && (value.indexOf('E') >= 0 || value.indexOf('e') >= 0)) {
                    try {
                        BigDecimal number = new BigDecimal(value.trim());
                        // SQL Server 的最大小数位数和精度均为 38，避免异常指数展开成超长字符串。
                        if (number.scale() >= -38 && number.scale() <= 38) {
                            ps.setString(columnIndex + 1, number.toPlainString());
                            return ps;
                        }
                    } catch (NumberFormatException ignored) {
                        // 非数字仍交给数据库处理，沿用原有脏数据收集逻辑。
                    }
                }
            }
            return super.fillPreparedStatementColumnType(ps, columnIndex, columnSqltype, typeName, column);
        }

        @Override
        protected List<String> columnsForMetaProbe() {
            // 关键字/含空白列名探测时加 [ ]，否则 select key from t 语法错
            List<String> quoted = new ArrayList<String>(columns.size());
            for (String column : columns) {
                quoted.add(SqlServerWriterUtil.translateColumnName(column));
            }
            return quoted;
        }

        @Override
        protected void calcWriteRecordSql() {
            if (!WRITE_MODE_UPSERT.equalsIgnoreCase(StringUtils.trim(writeMode))) {
                // insert(含缺省)走原有公共路径，行为保持不变
                super.calcWriteRecordSql();
                return;
            }

            List<String> valueHolders = new ArrayList<String>(columnNumber);
            for (int i = 0; i < columns.size(); i++) {
                valueHolders.add(calcValueHolder(resultSetMetaData.getRight().get(i)));
            }

            List<List<String>> uniqueGroups = SqlServerWriterUtil.parseUniqueIndexGroups(this.writerSliceConfig);
            List<String> updateColumns = this.writerSliceConfig.getList(Key.UPDATE_COLUMN, String.class);
            String conflictMode = this.writerSliceConfig.getString(CONFLICT_MODE);

            INSERT_OR_REPLACE_TEMPLATE = SqlServerWriterUtil.buildUpsertTemplate(
                    columns, valueHolders, uniqueGroups, updateColumns, conflictMode);
            writeRecordSql = String.format(INSERT_OR_REPLACE_TEMPLATE, table);
            LOG.info("SqlServerWriter write data [{}], writeMode: upsert, conflictMode: {}", writeRecordSql, conflictMode);
        }
    }

}
