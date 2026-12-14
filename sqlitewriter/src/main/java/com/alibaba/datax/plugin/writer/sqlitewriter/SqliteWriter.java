package com.alibaba.datax.plugin.writer.sqlitewriter;

import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.spi.Writer;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.common.util.DriverLoader;
import com.alibaba.datax.plugin.rdbms.util.CredentialUtil;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.alibaba.datax.plugin.rdbms.writer.Key;

import java.util.List;

/**
 * SQLite 本地文件库写入插件，复用 CommonRdbmsWriter 框架。
 *
 * <p>关键行为：</p>
 * <ul>
 * <li>无鉴权：username/password 可不配置，内部补占位串；</li>
 * <li>库文件不存在时自动创建（与 reader 的只读语义相对）；</li>
 * <li>writeMode 支持 insert（默认）/ replace（REPLACE INTO，需目标表有 PK/UNIQUE）；</li>
 * <li>连接默认追加 busy_timeout=60000：SQLite 文件级写锁串行化，
 *     多 task 并发写同一文件时等待而不是立刻报 SQLITE_BUSY；</li>
 * <li>等待超时仍 BUSY 时整批退避重试（见 {@link SqliteCommonWriter}），
 *     重试耗尽抛异常终止作业，绝不把锁冲突记成脏数据。</li>
 * </ul>
 */
public class SqliteWriter extends Writer {

    private static final DataBaseType DATABASE_TYPE = DataBaseType.SQLite;

    public static class Job extends Writer.Job {
        private Configuration originalConfig;
        private CommonRdbmsWriter.Job commonRdbmsWriterJob;

        @Override
        public void init() {
            this.originalConfig = super.getPluginJobConf();
            DriverLoader.loadDriver(this.originalConfig, "sqlite", "writer");
            // 先拦下只配单键/混用/空白的非法形态（connection 级账号新形态），
            // 再补占位账号；占位两键成套补在根节点，公共预处理会完成校验与物化
            CredentialUtil.validate(this.originalConfig);
            SqliteWriterUtil.fillAnonymousAuth(this.originalConfig);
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
            DriverLoader.loadDriver(this.writerSliceConfig, "sqlite", "writer");
            this.commonRdbmsWriterTask = new SqliteCommonWriter.Task(DATABASE_TYPE);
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