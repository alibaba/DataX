package com.alibaba.datax.plugin.writer.kingbasev9writer;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.alibaba.datax.plugin.rdbms.writer.Key;

import java.util.List;

/**
 * KingbaseES V9 Writer plugin.
 *
 * Supports KingbaseES V9 databases initialized with either compatibility mode:
 * pg mode (initdb --db-compatibility=pg) or oracle mode (initdb --db-compatibility=oracle).
 * The compatibility mode is selected via the "compatMode" parameter:
 *
 * - compatMode = pg (default): insert statements use "?::type" explicit casts,
 *   consistent with kingbaseeswriter;
 * - compatMode = oracle: insert statements use plain "?" placeholders, letting the
 *   KingbaseES V9 driver bind parameters following Oracle semantics.
 *
 * Built on top of the KingbaseES V9 JDBC driver (kingbase8-9.0.0).
 */
public class KingbaseV9Writer extends Writer {

	private static final DataBaseType DATABASE_TYPE = DataBaseType.KingbaseES;

	public static class Job extends Writer.Job {

		private Configuration originalConfig = null;
		private CommonRdbmsWriter.Job commonRdbmsWriterMaster;

		@Override
		public void init() {
			this.originalConfig = super.getPluginJobConf();

			// warn: not like mysql, KingbaseES V9 only supports insert mode
			String writeMode = this.originalConfig.getString(Key.WRITE_MODE);
			if (null != writeMode) {
				throw DataXException.asDataXException(DBUtilErrorCode.CONF_ERROR,
						String.format("写入模式(writeMode)配置有误. 因为KingbaseES V9不支持配置参数项 writeMode: %s, KingbaseES V9仅使用insert sql 插入数据. 请检查您的配置并作出修改.",
								writeMode));
			}

			// compatMode: pg (default) / oracle, corresponding to the two
			// compatibility modes of a KingbaseES V9 database instance
			String compatMode = this.originalConfig.getString(Constant.COMPAT_MODE,
					Constant.DEFAULT_COMPAT_MODE);
			if (!Constant.COMPAT_MODE_PG.equalsIgnoreCase(compatMode)
					&& !Constant.COMPAT_MODE_ORACLE.equalsIgnoreCase(compatMode)) {
				throw DataXException.asDataXException(DBUtilErrorCode.CONF_ERROR,
						String.format("兼容模式(compatMode)配置有误. KingbaseES V9仅支持 pg 或 oracle 两种兼容模式, 当前配置为: %s. 请检查您的配置并作出修改.",
								compatMode));
			}
			this.originalConfig.set(Constant.COMPAT_MODE, compatMode.toLowerCase());

			this.commonRdbmsWriterMaster = new CommonRdbmsWriter.Job(DATABASE_TYPE);
			this.commonRdbmsWriterMaster.init(this.originalConfig);
		}

		@Override
		public void prepare() {
			this.commonRdbmsWriterMaster.prepare(this.originalConfig);
		}

		@Override
		public List<Configuration> split(int mandatoryNumber) {
			return this.commonRdbmsWriterMaster.split(this.originalConfig, mandatoryNumber);
		}

		@Override
		public void post() {
			this.commonRdbmsWriterMaster.post(this.originalConfig);
		}

		@Override
		public void destroy() {
			this.commonRdbmsWriterMaster.destroy(this.originalConfig);
		}
	}

	public static class Task extends Writer.Task {

		private Configuration writerSliceConfig;
		private CommonRdbmsWriter.Task commonRdbmsWriterSlave;

		@Override
		public void init() {
			this.writerSliceConfig = super.getPluginJobConf();
			String compatMode = this.writerSliceConfig.getString(Constant.COMPAT_MODE,
					Constant.DEFAULT_COMPAT_MODE);

			if (Constant.COMPAT_MODE_ORACLE.equalsIgnoreCase(compatMode)) {
				// oracle compatibility mode: use plain "?" placeholders, letting the
				// KingbaseES V9 driver bind parameters following Oracle semantics
				this.commonRdbmsWriterSlave = new CommonRdbmsWriter.Task(DATABASE_TYPE);
			} else {
				// pg compatibility mode (default): "?::type" explicit casts,
				// consistent with kingbaseeswriter
				this.commonRdbmsWriterSlave = new CommonRdbmsWriter.Task(DATABASE_TYPE) {
					@Override
					public String calcValueHolder(String columnType) {
						if ("serial".equalsIgnoreCase(columnType)) {
							return "?::int";
						} else if ("bigserial".equalsIgnoreCase(columnType)) {
							return "?::int8";
						} else if ("bit".equalsIgnoreCase(columnType)) {
							return "?::bit varying";
						}
						return "?::" + columnType;
					}
				};
			}
			this.commonRdbmsWriterSlave.init(this.writerSliceConfig);
		}

		@Override
		public void prepare() {
			this.commonRdbmsWriterSlave.prepare(this.writerSliceConfig);
		}

		@Override
		public void startWrite(RecordReceiver recordReceiver) {
			this.commonRdbmsWriterSlave.startWrite(recordReceiver, this.writerSliceConfig,
					super.getTaskPluginCollector());
		}

		@Override
		public void post() {
			this.commonRdbmsWriterSlave.post(this.writerSliceConfig);
		}

		@Override
		public void destroy() {
			this.commonRdbmsWriterSlave.destroy(this.writerSliceConfig);
		}
	}
}
