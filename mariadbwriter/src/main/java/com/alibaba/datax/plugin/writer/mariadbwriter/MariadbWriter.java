package com.alibaba.datax.plugin.writer.mariadbwriter;

import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.DriverLoader;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.alibaba.datax.plugin.rdbms.writer.Key;

import java.util.List;

/**
 * MariaDB 走 MySQL 协议，写入逻辑完全复用 plugin-rdbms-util 的 CommonRdbmsWriter
 * （与 mysqlwriter 同一实现，仅 DataBaseType 与驱动不同：org.mariadb.jdbc.Driver，
 * 候选版本 1.8.0 / 2.7.15 / 3.0.11 / 3.5.11 由 DriverLoader 按 driverVersion 选用，默认 3.5.11）。
 *
 * <p>jdbcUrl 用 {@code jdbc:mariadb://}（mariadb-java-client 3.x 起不再接受
 * {@code jdbc:mysql://}）；也兼容用户直接配 {@code jdbc:mysql://}——本插件会改写前缀。
 * 其余配置项与 mysqlwriter 完全一致。</p>
 *
 * <p>本类与 MysqlWriter 结构同构（Job/Task 生命周期逐一委派给 CommonRdbmsWriter），
 * 不复制任何写入逻辑；不能直接继承 MysqlWriter：框架按 plugin.json 的
 * {@code class + "$Job"/"$Task"} 反射加载内部类（LoadUtil），Java 内部类不随继承转移，
 * 空子类会在运行期报找不到 {@code MariadbWriter$Job}。</p>
 */
public class MariadbWriter extends Writer {

    private static final DataBaseType DATABASE_TYPE = DataBaseType.MariaDB;

    /** mariadb-java-client 3.x 只认 jdbc:mariadb:；用户按 MySQL 习惯写 jdbc:mysql: 时改写。 */
    static Configuration normalizeJdbcUrl(Configuration config) {
        List<Object> conns = config.getList(com.alibaba.datax.plugin.rdbms.writer.Constant.CONN_MARK, Object.class);
        if (conns == null) {
            return config;
        }
        for (int i = 0; i < conns.size(); i++) {
            Configuration conn = Configuration.from(conns.get(i).toString());
            String url = conn.getString(Key.JDBC_URL);
            if (url != null && url.trim().startsWith("jdbc:mysql:")) {
                config.set(String.format("%s[%d].%s",
                                com.alibaba.datax.plugin.rdbms.writer.Constant.CONN_MARK, i, Key.JDBC_URL),
                        url.trim().replaceFirst("^jdbc:mysql:", "jdbc:mariadb:"));
            }
        }
        return config;
    }

    public static class Job extends Writer.Job {
        private Configuration originalConfig = null;
        private CommonRdbmsWriter.Job commonRdbmsWriterJob;

        @Override
        public void preCheck() {
            this.init();
            this.commonRdbmsWriterJob.writerPreCheck(this.originalConfig, DATABASE_TYPE);
        }

        @Override
        public void init() {
            this.originalConfig = normalizeJdbcUrl(super.getPluginJobConf());
            DriverLoader.loadDriver(this.originalConfig, "mariadb", "writer");
            this.commonRdbmsWriterJob = new CommonRdbmsWriter.Job(DATABASE_TYPE);
            this.commonRdbmsWriterJob.init(this.originalConfig);
        }

        @Override
        public void prepare() {
            this.commonRdbmsWriterJob.prepare(this.originalConfig);
        }

        @Override
        public List<Configuration> split(int mandatoryNumber) {
            return this.commonRdbmsWriterJob.split(this.originalConfig, mandatoryNumber);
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
            this.writerSliceConfig = normalizeJdbcUrl(super.getPluginJobConf());
            DriverLoader.loadDriver(this.writerSliceConfig, "mariadb", "writer");
            this.commonRdbmsWriterTask = new CommonRdbmsWriter.Task(DATABASE_TYPE);
            this.commonRdbmsWriterTask.init(this.writerSliceConfig);
        }

        @Override
        public void prepare() {
            this.commonRdbmsWriterTask.prepare(this.writerSliceConfig);
        }

        @Override
        public void startWrite(RecordReceiver recordReceiver) {
            this.commonRdbmsWriterTask.startWrite(recordReceiver, this.writerSliceConfig,
                    super.getTaskPluginCollector());
        }

        @Override
        public void post() {
            this.commonRdbmsWriterTask.post(this.writerSliceConfig);
        }

        @Override
        public void destroy() {
            this.commonRdbmsWriterTask.destroy(this.writerSliceConfig);
        }

        @Override
        public boolean supportFailOver() {
            // 框架在 init 之后才调用；这里容忍未 init（直接读插件配置），便于单测与防御
            Configuration conf = this.writerSliceConfig != null
                    ? this.writerSliceConfig : super.getPluginJobConf();
            String writeMode = conf == null ? null : conf.getString(Key.WRITE_MODE);
            return "replace".equalsIgnoreCase(writeMode);
        }
    }
}