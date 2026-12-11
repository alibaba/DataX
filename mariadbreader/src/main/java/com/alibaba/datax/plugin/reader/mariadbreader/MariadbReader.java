package com.alibaba.datax.plugin.reader.mariadbreader;

import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.DriverLoader;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.reader.Constant;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * MariaDB 走 MySQL 协议，读取逻辑完全复用 plugin-rdbms-util 的 CommonRdbmsReader
 * （与 mysqlreader 同一实现，仅 DataBaseType 与驱动不同：org.mariadb.jdbc.Driver，
 * 候选版本 1.8.0 / 2.7.15 / 3.0.11 / 3.5.11 由 DriverLoader 按 driverVersion 选用，默认 3.5.11）。
 *
 * <p>jdbcUrl 用 {@code jdbc:mariadb://}（mariadb-java-client 3.x 起不再接受
 * {@code jdbc:mysql://}）；也兼容用户直接配 {@code jdbc:mysql://}——本插件会改写前缀。
 * 其余配置项与 mysqlreader 完全一致。</p>
 *
 * <p>本类与 MysqlReader 结构同构（Job/Task 生命周期逐一委派给 CommonRdbmsReader），
 * 不复制任何读取逻辑；不能直接继承 MysqlReader：框架按 plugin.json 的
 * {@code class + "$Job"/"$Task"} 反射加载内部类（LoadUtil），Java 内部类不随继承转移，
 * 空子类会在运行期报找不到 {@code MariadbReader$Job}。</p>
 */
public class MariadbReader extends Reader {

    private static final DataBaseType DATABASE_TYPE = DataBaseType.MariaDB;

    /** mariadb-java-client 3.x 只认 jdbc:mariadb:；用户按 MySQL 习惯写 jdbc:mysql: 时改写。 */
    static Configuration normalizeJdbcUrl(Configuration config) {
        List<Object> conns = config.getList(Constant.CONN_MARK, Object.class);
        if (conns == null) {
            return config;
        }
        for (int i = 0; i < conns.size(); i++) {
            Configuration conn = Configuration.from(conns.get(i).toString());
            List<String> urls = conn.getList(com.alibaba.datax.plugin.rdbms.reader.Key.JDBC_URL, String.class);
            if (urls == null) {
                continue;
            }
            boolean changed = false;
            for (int j = 0; j < urls.size(); j++) {
                String url = urls.get(j);
                if (url != null && url.trim().startsWith("jdbc:mysql:")) {
                    urls.set(j, url.trim().replaceFirst("^jdbc:mysql:", "jdbc:mariadb:"));
                    changed = true;
                }
            }
            if (changed) {
                config.set(String.format("%s[%d].%s", Constant.CONN_MARK, i,
                        com.alibaba.datax.plugin.rdbms.reader.Key.JDBC_URL), urls);
            }
        }
        return config;
    }

    public static class Job extends Reader.Job {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);

        private Configuration originalConfig = null;
        private CommonRdbmsReader.Job commonRdbmsReaderJob;

        @Override
        public void init() {
            this.originalConfig = normalizeJdbcUrl(super.getPluginJobConf());
            DriverLoader.loadDriver(this.originalConfig, "mariadb", "reader");

            Integer userConfigedFetchSize = this.originalConfig.getInt(Constant.FETCH_SIZE);
            if (userConfigedFetchSize != null) {
                LOG.warn("对 mariadbreader 不需要配置 fetchSize, mariadbreader 将会忽略这项配置. 如果您不想再看到此警告,请去除fetchSize 配置.");
            }
            // mariadb-java-client 默认按行流式读取；3.x 拒绝负数 fetchSize
            // （实测 3.5.11 setFetchSize(Integer.MIN_VALUE) 报 invalid fetch size），
            // 不能沿用 mysqlreader 的 Integer.MIN_VALUE 哨兵值，保持 0（驱动默认流式）。
            this.originalConfig.set(Constant.FETCH_SIZE, 0);

            this.commonRdbmsReaderJob = new CommonRdbmsReader.Job(DATABASE_TYPE);
            this.commonRdbmsReaderJob.init(this.originalConfig);
        }

        @Override
        public void preCheck() {
            init();
            this.commonRdbmsReaderJob.preCheck(this.originalConfig, DATABASE_TYPE);
        }

        @Override
        public List<Configuration> split(int adviceNumber) {
            return this.commonRdbmsReaderJob.split(this.originalConfig, adviceNumber);
        }

        @Override
        public void post() {
            this.commonRdbmsReaderJob.post(this.originalConfig);
        }

        @Override
        public void destroy() {
            this.commonRdbmsReaderJob.destroy(this.originalConfig);
        }
    }

    public static class Task extends Reader.Task {

        private Configuration readerSliceConfig;
        private CommonRdbmsReader.Task commonRdbmsReaderTask;

        @Override
        public void init() {
            this.readerSliceConfig = normalizeJdbcUrl(super.getPluginJobConf());
            DriverLoader.loadDriver(this.readerSliceConfig, "mariadb", "reader");
            this.commonRdbmsReaderTask = new CommonRdbmsReader.Task(DATABASE_TYPE,
                    super.getTaskGroupId(), super.getTaskId());
            this.commonRdbmsReaderTask.init(this.readerSliceConfig);
        }

        @Override
        public void startRead(RecordSender recordSender) {
            int fetchSize = this.readerSliceConfig.getInt(Constant.FETCH_SIZE, 0);
            this.commonRdbmsReaderTask.startRead(this.readerSliceConfig, recordSender,
                    super.getTaskPluginCollector(), fetchSize);
        }

        @Override
        public void post() {
            this.commonRdbmsReaderTask.post(this.readerSliceConfig);
        }

        @Override
        public void destroy() {
            this.commonRdbmsReaderTask.destroy(this.readerSliceConfig);
        }
    }
}