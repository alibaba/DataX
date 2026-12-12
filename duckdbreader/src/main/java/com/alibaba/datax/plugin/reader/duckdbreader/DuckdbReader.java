package com.alibaba.datax.plugin.reader.duckdbreader;

import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.spi.Reader;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.DriverLoader;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.reader.Constant;
import com.alibaba.datax.plugin.rdbms.util.CredentialUtil;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * DuckDB 本地文件库读取插件，复用 CommonRdbmsReader 框架。
 *
 * <p>关键行为：</p>
 * <ul>
 * <li>无鉴权：username/password 可不配置，内部补占位串；</li>
 * <li>只读打开（duckdb.read_only=true）：库文件不存在直接报错；允许多个只读进程并发；</li>
 * <li>DuckDB 结果集全量物化，不支持流式读取，fetchSize 配置被忽略；</li>
 * <li>LIST/STRUCT/MAP/JSON/UUID/HUGEINT/TIMESTAMPTZ 等扩展类型统一按字符串传递，
 *     其中复合类型在 table 模式下经 to_json 投影输出标准 JSON（见 {@link DuckdbCommonReader}）。</li>
 * </ul>
 *
 * <p><b>并发约束</b>：DuckDB 文件锁是进程级的。同一库文件同一时刻只能被一个进程
 * 以可写方式打开；DataX 单进程内多 task 共享没问题，但不要与另一个 DataX 作业
 * 或其他进程同时写同一文件。纯读场景多个只读进程可以并发。</p>
 */
public class DuckdbReader extends Reader {

    private static final DataBaseType DATABASE_TYPE = DataBaseType.DuckDB;

    public static class Job extends Reader.Job {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);

        private Configuration originalConfig;
        private CommonRdbmsReader.Job commonRdbmsReaderJob;

        @Override
        public void init() {
            this.originalConfig = super.getPluginJobConf();
            DriverLoader.loadDriver(this.originalConfig, "duckdb", "reader");

            // 先拦下只配单键/混用/空白的非法形态（connection 级账号新形态），
            // 再补占位账号；占位两键成套补在根节点，公共预处理会完成校验与物化
            CredentialUtil.validate(this.originalConfig);
            DuckdbPluginUtil.fillAnonymousAuth(this.originalConfig);

            Integer userConfigedFetchSize = this.originalConfig.getInt(Constant.FETCH_SIZE);
            if (userConfigedFetchSize != null) {
                LOG.warn("duckdbreader 不支持流式读取, 将忽略 fetchSize 配置. 如果您不想再看到此警告, 请去除 fetchSize 配置.");
            }
            this.originalConfig.set(Constant.FETCH_SIZE, Constant.DEFAULT_FETCH_SIZE);

            this.commonRdbmsReaderJob = new DuckdbCommonReader.Job(DATABASE_TYPE);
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
            DriverLoader.loadDriver(this.readerSliceConfig, "duckdb", "reader");
            this.commonRdbmsReaderSlave = new DuckdbCommonReader.Task(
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