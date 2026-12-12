package com.alibaba.datax.plugin.writer.postgresqlwriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.CredentialUtil;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.common.util.DriverLoader;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.alibaba.datax.plugin.rdbms.writer.Constant;
import com.alibaba.datax.plugin.rdbms.writer.Key;
import org.apache.commons.lang3.StringUtils;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

public class PostgresqlWriter extends Writer {
	private static final DataBaseType DATABASE_TYPE = DataBaseType.PostgreSQL;

	// writeMode 可选值：insert(默认，与历史行为一致)、upsert(INSERT ... ON CONFLICT，需 PostgreSQL 9.5+)
	public static final String WRITE_MODE_INSERT = "insert";
	public static final String WRITE_MODE_UPSERT = "upsert";

	// upsert 冲突目标列（对应目标表主键/唯一约束列），writeMode=upsert 时必填
	public static final String UNIQUE_INDEX_COLUMN = "uniqueIndexColumn";
	// upsert 冲突时更新的列，可选；缺省更新全部非冲突列
	public static final String UPDATE_COLUMNS = "updateColumns";
	// upsert 冲突处理策略：replace(默认，DO UPDATE)、ignore(DO NOTHING)
	public static final String CONFLICT_MODE = "conflictMode";
	public static final String CONFLICT_MODE_REPLACE = "replace";
	public static final String CONFLICT_MODE_IGNORE = "ignore";

	public static class Job extends Writer.Job {
		private Configuration originalConfig = null;
		private CommonRdbmsWriter.Job commonRdbmsWriterMaster;

		@Override
		public void init() {
			this.originalConfig = super.getPluginJobConf();
			DriverLoader.loadDriver(this.originalConfig, "postgresql", "writer");

			String writeMode = this.originalConfig.getString(Key.WRITE_MODE);
			if (null != writeMode) {
				String mode = writeMode.trim().toLowerCase();
				if (WRITE_MODE_UPSERT.equals(mode)) {
					PostgresqlWriterUtil.validateUpsertConf(this.originalConfig);
					checkServerVersionForUpsert(this.originalConfig);

					// 公共预处理链路只识别 insert/replace/update；这里按 insert 完成预处理，
					// upsert 的真实 SQL 模板由 Task 阶段依据目标表列类型生成（见 calcWriteRecordSql）。
					this.originalConfig.set(Key.WRITE_MODE, WRITE_MODE_INSERT);
					try {
						initCommonRdbmsWriter();
					} finally {
						this.originalConfig.set(Key.WRITE_MODE, WRITE_MODE_UPSERT);
					}
					// column 配置为 * 时，预处理展开为真实列后再复核子集约束
					PostgresqlWriterUtil.validateUpsertConf(this.originalConfig);
					return;
				}
				if (!WRITE_MODE_INSERT.equals(mode)) {
					throw DataXException.asDataXException(DBUtilErrorCode.CONF_ERROR,
						String.format("写入模式(writeMode)配置有误. PostgreSQL 仅支持 writeMode 为 insert(默认) 或 upsert, 不支持: %s. 请检查您的配置并作出修改.", writeMode));
				}
			}

			initCommonRdbmsWriter();
		}

		private void initCommonRdbmsWriter() {
			this.commonRdbmsWriterMaster = new CommonRdbmsWriter.Job(DATABASE_TYPE);
			this.commonRdbmsWriterMaster.init(this.originalConfig);
		}

		// INSERT ... ON CONFLICT 语法要求 PostgreSQL 9.5 及以上；低版本直接报错，避免把不支持的 SQL 发到服务端
		private void checkServerVersionForUpsert(Configuration config) {
			List<Object> connections = config.getList(Constant.CONN_MARK, Object.class);
			if (connections == null || connections.isEmpty()) {
				// connection 缺失时由公共预处理给出报错
				return;
			}
			// 本方法在公共预处理之前执行：先完成二选一/配套校验与物化（幂等，公共 init 会再调）
			CredentialUtil.validateAndMaterialize(config);
			for (Object conn : connections) {
				Configuration connConf = Configuration.from(conn.toString());
				String jdbcUrl = connConf.getString(Key.JDBC_URL);
				// 生效账号已物化到 connection[i]（外层形态下即外层账号）
				String username = connConf.getString(Key.USERNAME);
				String password = connConf.getString(Key.PASSWORD);
				Connection connection = DBUtil.getConnection(DATABASE_TYPE, jdbcUrl, username, password);
				try {
					String version = connection.getMetaData().getDatabaseProductVersion();
					if (!PostgresqlWriterUtil.supportUpsert(version)) {
						throw DataXException.asDataXException(DBUtilErrorCode.CONF_ERROR,
							String.format("写入模式(writeMode)配置为 upsert, 但 PostgreSQL 服务端版本 [%s] 低于 9.5, 不支持 INSERT ... ON CONFLICT 语法. 请升级数据库或改用 insert 模式.", version));
					}
				} catch (SQLException e) {
					throw DataXException.asDataXException(DBUtilErrorCode.CONF_ERROR,
						String.format("写入模式(writeMode)配置为 upsert, 但获取 PostgreSQL 服务端版本失败, 无法确认是否支持 INSERT ... ON CONFLICT 语法(需 9.5 及以上). jdbcUrl: %s", jdbcUrl), e);
				} finally {
					DBUtil.closeDBResources(null, null, connection);
				}
			}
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
			DriverLoader.loadDriver(this.writerSliceConfig, "postgresql", "writer");
			this.commonRdbmsWriterSlave = new PgCommonWriter.Task(this.writerSliceConfig);
			this.commonRdbmsWriterSlave.init(this.writerSliceConfig);
		}

		@Override
		public void prepare() {
			this.commonRdbmsWriterSlave.prepare(this.writerSliceConfig);
		}

		public void startWrite(RecordReceiver recordReceiver) {
			this.commonRdbmsWriterSlave.startWrite(recordReceiver, this.writerSliceConfig, super.getTaskPluginCollector());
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

	// 包级可见以便单元测试；insert(含缺省)完全走公共路径，upsert 在公共路径之外生成 ON CONFLICT 语句
	static class PgWriterTask extends CommonRdbmsWriter.Task {
		private final Configuration sliceConfig;

		PgWriterTask(Configuration sliceConfig) {
			super(DATABASE_TYPE);
			this.sliceConfig = sliceConfig;
		}

		@Override
		public String calcValueHolder(String columnType) {
			return PostgresqlWriterUtil.valueHolder(columnType);
		}

		@Override
		protected void calcWriteRecordSql() {
			if (!WRITE_MODE_UPSERT.equalsIgnoreCase(StringUtils.trim(writeMode))) {
				// insert(含缺省)走原有公共路径，行为保持不变
				super.calcWriteRecordSql();
				return;
			}

			// upsert：占位符与 insert 路径一致，按目标表列类型 ?::type 强转
			List<String> valueHolders = new ArrayList<String>(columnNumber);
			for (int i = 0; i < columns.size(); i++) {
				String type = resultSetMetaData.getRight().get(i);
				valueHolders.add(calcValueHolder(type));
			}

			List<String> uniqueIndexColumns = this.sliceConfig.getList(UNIQUE_INDEX_COLUMN, String.class);
			List<String> updateColumns = this.sliceConfig.getList(UPDATE_COLUMNS, String.class);
			String conflictMode = this.sliceConfig.getString(CONFLICT_MODE, CONFLICT_MODE_REPLACE);

			INSERT_OR_REPLACE_TEMPLATE = PostgresqlWriterUtil.buildUpsertTemplate(
					columns, valueHolders, uniqueIndexColumns, updateColumns, conflictMode);
			writeRecordSql = String.format(INSERT_OR_REPLACE_TEMPLATE, table);
			LOG.info("PostgresqlWriter write data [{}], writeMode: upsert", writeRecordSql);
		}
	}

}
