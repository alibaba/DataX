package com.alibaba.datax.plugin.reader.sqlitereader;

import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.DriverLoader;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.reader.Constant;
import com.alibaba.datax.plugin.rdbms.reader.Key;
import com.alibaba.datax.plugin.rdbms.util.CredentialUtil;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * SQLite 本地文件库读取插件，复用 CommonRdbmsReader 框架。
 *
 * <p>与网络型数据库的差异：</p>
 * <ul>
 * <li>无鉴权：username/password 可不配置，内部补空串；</li>
 * <li>只读打开（open_mode=1），库文件不存在直接报错而不是新建空库；</li>
 * <li>驱动不支持流式读取（setFetchSize 为空实现），fetchSize 配置被忽略；</li>
 * <li>DATE/TIME 列按声明类型读字符串（SQLite 动态类型，同一列可能混存
 *     epoch 毫秒与文本日期，rs.getDate/getTime 对混存数据会解析失败），
 *     统一交由下游按 DataX 时间格式解析。</li>
 * </ul>
 */
public class SqliteReader extends Reader {

    private static final DataBaseType DATABASE_TYPE = DataBaseType.SQLite;

    public static class Job extends Reader.Job {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);

        private Configuration originalConfig;
        private CommonRdbmsReader.Job commonRdbmsReaderJob;

        @Override
        public void init() {
            this.originalConfig = super.getPluginJobConf();
            DriverLoader.loadDriver(this.originalConfig, "sqlite", "reader");

            // 先拦下只配单键/混用/空白的非法形态（connection 级账号新形态），
            // 再补占位账号；占位两键成套补在根节点，公共预处理会完成校验与物化
            CredentialUtil.validate(this.originalConfig);
            SqlitePluginUtil.fillAnonymousAuth(this.originalConfig);

            Integer userConfigedFetchSize = this.originalConfig.getInt(Constant.FETCH_SIZE);
            if (userConfigedFetchSize != null) {
                LOG.warn("sqlitereader 不支持流式读取, 将忽略 fetchSize 配置. 如果您不想再看到此警告, 请去除 fetchSize 配置.");
            }
            this.originalConfig.set(Constant.FETCH_SIZE, Constant.DEFAULT_FETCH_SIZE);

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
        private CommonRdbmsReader.Task commonRdbmsReaderSlave;

        @Override
        public void init() {
            this.readerSliceConfig = super.getPluginJobConf();
            DriverLoader.loadDriver(this.readerSliceConfig, "sqlite", "reader");
            this.commonRdbmsReaderSlave = new SqliteCommonReader.Task(
                    DATABASE_TYPE, super.getTaskGroupId(), super.getTaskId());
            this.commonRdbmsReaderSlave.init(this.readerSliceConfig);
        }

        @Override
        public void startRead(RecordSender recordSender) {
            int fetchSize = this.readerSliceConfig.getInt(Constant.FETCH_SIZE, Constant.DEFAULT_FETCH_SIZE);
            this.commonRdbmsReaderSlave.startRead(this.readerSliceConfig, recordSender,
                    super.getTaskPluginCollector(), fetchSize);
        }

        @Override
        public void post() {
            this.commonRdbmsReaderSlave.post(this.readerSliceConfig);
        }

        @Override
        public void destroy() {
            this.commonRdbmsReaderSlave.destroy(this.readerSliceConfig);
        }
    }
}