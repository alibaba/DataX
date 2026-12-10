package com.alibaba.datax.plugin.writer.oraclewriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.common.util.DriverLoader;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.alibaba.datax.plugin.rdbms.writer.Key;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;

public class OracleWriter extends Writer {
	private static final DataBaseType DATABASE_TYPE = DataBaseType.Oracle;

	// writeMode 可选值：缺省(历史行为，insert)、insert、merge(MERGE INTO 冲突更新)
	public static final String WRITE_MODE_INSERT = "insert";
	public static final String WRITE_MODE_MERGE = "merge";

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
			DriverLoader.loadDriver(this.originalConfig, "oracle", "writer");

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
			if (!WRITE_MODE_MERGE.equals(mode)) {
				throw DataXException
						.asDataXException(
								DBUtilErrorCode.CONF_ERROR,
								String.format(
										"写入模式(writeMode)配置有误. Oracle 仅支持 writeMode 为 insert(默认) 或 merge, 不支持: %s. 请检查您的配置并作出修改",
										writeMode));
			}

			OracleWriterUtil.validateMergeConf(this.originalConfig);
			// 公共预处理链路只识别 insert/replace/update；这里按 insert 完成预处理，
			// merge 的真实 SQL 模板由 Task 阶段生成（见 OracleWriterTask.calcWriteRecordSql）。
			this.originalConfig.set(Key.WRITE_MODE, WRITE_MODE_INSERT);
			try {
				initCommonRdbmsWriter();
			} finally {
				this.originalConfig.set(Key.WRITE_MODE, WRITE_MODE_MERGE);
			}
			// column 配置为 * 时，预处理展开为真实列后再复核子集约束
			OracleWriterUtil.validateMergeConf(this.originalConfig);
		}

		private void initCommonRdbmsWriter() {
			this.commonRdbmsWriterJob = new CommonRdbmsWriter.Job(
					DATABASE_TYPE);
			this.commonRdbmsWriterJob.init(this.originalConfig);
		}

		@Override
		public void prepare() {
            //oracle实跑先不做权限检查
            //this.commonRdbmsWriterJob.privilegeValid(this.originalConfig, DATABASE_TYPE);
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
			DriverLoader.loadDriver(this.writerSliceConfig, "oracle", "writer");
			this.commonRdbmsWriterTask = new OracleWriterTask(this.writerSliceConfig);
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

	// 包级可见以便单元测试；insert(含缺省)完全走公共路径，merge 在公共路径之外生成 MERGE INTO 语句
	static class OracleWriterTask extends CommonRdbmsWriter.Task {
		private final Configuration writerSliceConfig;

		OracleWriterTask(Configuration writerSliceConfig) {
			super(DATABASE_TYPE);
			this.writerSliceConfig = writerSliceConfig;
		}

		@Override
		protected void calcWriteRecordSql() {
			if (!WRITE_MODE_MERGE.equalsIgnoreCase(StringUtils.trim(writeMode))) {
				// insert(含缺省)走原有公共路径，行为保持不变
				super.calcWriteRecordSql();
				return;
			}

			List<String> valueHolders = new ArrayList<String>(columnNumber);
			for (int i = 0; i < columns.size(); i++) {
				valueHolders.add(calcValueHolder(resultSetMetaData.getRight().get(i)));
			}

			List<String> uniqueIndexColumns = this.writerSliceConfig.getList(Key.UNIQUE_INDEX_COLUMN, String.class);
			List<String> updateColumns = this.writerSliceConfig.getList(Key.UPDATE_COLUMN, String.class);

			INSERT_OR_REPLACE_TEMPLATE = OracleWriterUtil.buildMergeTemplate(
					columns, valueHolders, uniqueIndexColumns, updateColumns);
			writeRecordSql = String.format(INSERT_OR_REPLACE_TEMPLATE, table);
			LOG.info("OracleWriter write data [{}], writeMode: merge", writeRecordSql);
		}
	}

}
