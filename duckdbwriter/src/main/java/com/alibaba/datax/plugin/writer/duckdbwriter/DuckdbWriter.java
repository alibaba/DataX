package com.alibaba.datax.plugin.writer.duckdbwriter;

import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.DriverLoader;
import com.alibaba.datax.plugin.rdbms.util.CredentialUtil;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;

import java.util.List;

/**
 * DuckDB 本地文件库写入插件，复用 CommonRdbmsWriter 框架。
 *
 * <p>关键行为：</p>
 * <ul>
 * <li>无鉴权：username/password 可不配置，内部补占位串；库文件不存在时自动创建；</li>
 * <li>writeMode：insert（默认）/ replace（映射为 INSERT OR REPLACE INTO，
 *     DuckDB 不支持 REPLACE INTO 语法；目标表必须有 PK/UNIQUE 约束，否则引擎报错）；</li>
 * <li>LIST/STRUCT/JSON 列接受 JSON 字符串，占位符 CAST(? AS 目标类型)（见 {@link DuckdbCommonWriter}）；</li>
 * <li>文件锁是进程级的：DataX 单进程内多 task 并发写安全；
 *     不要与另一个进程同时写同一库文件。</li>
 * </ul>
 */
public class DuckdbWriter extends Writer {

    private static final DataBaseType DATABASE_TYPE = DataBaseType.DuckDB;

    public static class Job extends Writer.Job {
        private Configuration originalConfig;
        private CommonRdbmsWriter.Job commonRdbmsWriterJob;

        @Override
        public void init() {
            this.originalConfig = super.getPluginJobConf();
            DriverLoader.loadDriver(this.originalConfig, "duckdb", "writer");
            // 先拦下只配单键/混用/空白的非法形态（connection 级账号新形态），
            // 再补占位账号；占位两键成套补在根节点，公共预处理会完成校验与物化
            CredentialUtil.validate(this.originalConfig);
            DuckdbWriterUtil.fillAnonymousAuth(this.originalConfig);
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
            this.writerSliceConfig = super.getPluginJobConf();
            DriverLoader.loadDriver(this.writerSliceConfig, "duckdb", "writer");
            this.commonRdbmsWriterTask = new DuckdbCommonWriter.Task(DATABASE_TYPE);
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
    }
}