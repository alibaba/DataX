package com.alibaba.datax.plugin.rdbms.writer;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.CredentialUtil;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.util.RdbmsException;
import com.alibaba.datax.plugin.rdbms.writer.util.OriginalConfPretreatmentUtil;
import com.alibaba.datax.plugin.rdbms.writer.util.WriterUtil;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientConnectionException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;

public class CommonRdbmsWriter {

    public static class Job {
        private DataBaseType dataBaseType;

        private static final Logger LOG = LoggerFactory
                .getLogger(Job.class);

        public Job(DataBaseType dataBaseType) {
            this.dataBaseType = dataBaseType;
            OriginalConfPretreatmentUtil.DATABASE_TYPE = this.dataBaseType;
        }

        public void init(Configuration originalConfig) {
            // 防御：prepare 会把单表配置的 connection 展平并移除；同一份配置对象再次 init
            // （如测试驱动、嵌入式复用）时先还原 connection，避免 simplifyConf 处 NPE。
            restoreConnectionIfFlattened(originalConfig);
            OriginalConfPretreatmentUtil.doPretreatment(originalConfig, this.dataBaseType);

            LOG.debug("After job init(), originalConfig now is:[\n{}\n]",
                    originalConfig.toJSON());
        }

        /**
         * connection 已被 prepare 展平移除、但顶层留有 jdbcUrl/table 时，还原成 connection 形态。
         * 正常框架流程（init → prepare → split）不会命中；仅重复 init 同一配置对象时生效。
         */
        private static void restoreConnectionIfFlattened(Configuration config) {
            if (config.get(Constant.CONN_MARK) != null) {
                return;
            }
            String jdbcUrl = config.getString(Key.JDBC_URL);
            String table = config.getString(Key.TABLE);
            if (StringUtils.isBlank(jdbcUrl) || StringUtils.isBlank(table)) {
                // 确实没配 connection，交给 doPretreatment 给出标准报错
                return;
            }
            Configuration conn = Configuration.from("{}");
            conn.set(Key.JDBC_URL, jdbcUrl);
            conn.set(Key.TABLE, Collections.singletonList(table));
            config.set(Constant.CONN_MARK, Collections.singletonList(conn.getInternal()));
        }

        /*目前只支持MySQL Writer跟Oracle Writer;检查PreSQL跟PostSQL语法以及insert，delete权限*/
        public void writerPreCheck(Configuration originalConfig, DataBaseType dataBaseType) {
            /*检查PreSql跟PostSql语句*/
            prePostSqlValid(originalConfig, dataBaseType);
            /*检查insert 跟delete权限*/
            privilegeValid(originalConfig, dataBaseType);
        }

        public void prePostSqlValid(Configuration originalConfig, DataBaseType dataBaseType) {
            /*检查PreSql跟PostSql语句*/
            WriterUtil.preCheckPrePareSQL(originalConfig, dataBaseType);
            WriterUtil.preCheckPostSQL(originalConfig, dataBaseType);
        }

        public void privilegeValid(Configuration originalConfig, DataBaseType dataBaseType) {
            /*检查insert 跟delete权限*/
            List<Object> connections = originalConfig.getList(Constant.CONN_MARK,
                    Object.class);

            for (int i = 0, len = connections.size(); i < len; i++) {
                Configuration connConf = Configuration.from(connections.get(i).toString());
                String jdbcUrl = connConf.getString(Key.JDBC_URL);
                // 生效账号已物化到 connection[i]（外层形态下即外层账号）
                String username = connConf.getString(Key.USERNAME);
                String password = connConf.getString(Key.PASSWORD);
                List<String> expandedTables = connConf.getList(Key.TABLE, String.class);
                boolean hasInsertPri = DBUtil.checkInsertPrivilege(dataBaseType, jdbcUrl, username, password, expandedTables);

                if (!hasInsertPri) {
                    throw RdbmsException.asInsertPriException(dataBaseType, username, jdbcUrl);
                }

                if (DBUtil.needCheckDeletePrivilege(originalConfig)) {
                    boolean hasDeletePri = DBUtil.checkDeletePrivilege(dataBaseType, jdbcUrl, username, password, expandedTables);
                    if (!hasDeletePri) {
                        throw RdbmsException.asDeletePriException(dataBaseType, username, jdbcUrl);
                    }
                }
            }
        }

        // 一般来说，是需要推迟到 task 中进行pre 的执行（单表情况例外）
        public void prepare(Configuration originalConfig) {
            int tableNumber = originalConfig.getInt(Constant.TABLE_NUMBER_MARK);
            if (tableNumber == 1) {
                List<Object> conns = originalConfig.getList(Constant.CONN_MARK,
                        Object.class);
                if (null == conns || conns.isEmpty()) {
                    // 防御：重复 prepare 同一配置对象时 connection 已被上一次移除，
                    // 顶层 jdbcUrl/table 已展平，无需重复处理
                    LOG.debug("connection already flattened, skip single-table prepare.");
                } else {
                Configuration connConf = Configuration.from(conns.get(0)
                        .toString());

                // 这里的 jdbcUrl 已经 append 了合适后缀参数
                String jdbcUrl = connConf.getString(Key.JDBC_URL);
                originalConfig.set(Key.JDBC_URL, jdbcUrl);

                // 单表展平：把 connection[0] 的物化账号提升到根，供 post()/Task 读取
                CredentialUtil.promote(originalConfig, connConf);
                String username = originalConfig.getString(Key.USERNAME);
                String password = originalConfig.getString(Key.PASSWORD);

                String table = connConf.getList(Key.TABLE, String.class).get(0);
                originalConfig.set(Key.TABLE, table);

                List<String> preSqls = originalConfig.getList(Key.PRE_SQL,
                        String.class);
                List<String> renderedPreSqls = WriterUtil.renderPreOrPostSqls(
                        preSqls, table);

                originalConfig.remove(Constant.CONN_MARK);
                if (null != renderedPreSqls && !renderedPreSqls.isEmpty()) {
                    // 说明有 preSql 配置，则此处删除掉
                    originalConfig.remove(Key.PRE_SQL);

                    Connection conn = DBUtil.getConnection(dataBaseType,
                            jdbcUrl, username, password);
                    try {
                        LOG.info("Begin to execute preSqls:[{}]. context info:{}.",
                                StringUtils.join(renderedPreSqls, ";"), jdbcUrl);
                        WriterUtil.executeSqls(conn, renderedPreSqls, jdbcUrl, dataBaseType);
                    } finally {
                        DBUtil.closeDBResources(null, null, conn);
                    }
                }
                }
            }

            LOG.debug("After job prepare(), originalConfig now is:[\n{}\n]",
                    originalConfig.toJSON());
        }

        public List<Configuration> split(Configuration originalConfig,
                                         int mandatoryNumber) {
            return WriterUtil.doSplit(originalConfig, mandatoryNumber);
        }

        // 一般来说，是需要推迟到 task 中进行post 的执行（单表情况例外）
        public void post(Configuration originalConfig) {
            int tableNumber = originalConfig.getInt(Constant.TABLE_NUMBER_MARK);
            if (tableNumber == 1) {
                String username = originalConfig.getString(Key.USERNAME);
                String password = originalConfig.getString(Key.PASSWORD);

                // 已经由 prepare 进行了appendJDBCSuffix处理
                String jdbcUrl = originalConfig.getString(Key.JDBC_URL);

                String table = originalConfig.getString(Key.TABLE);

                List<String> postSqls = originalConfig.getList(Key.POST_SQL,
                        String.class);
                List<String> renderedPostSqls = WriterUtil.renderPreOrPostSqls(
                        postSqls, table);

                if (null != renderedPostSqls && !renderedPostSqls.isEmpty()) {
                    // 说明有 postSql 配置，则此处删除掉
                    originalConfig.remove(Key.POST_SQL);

                    Connection conn = DBUtil.getConnection(this.dataBaseType,
                            jdbcUrl, username, password);

                    try {
                        LOG.info("Begin to execute postSqls:[{}]. context info:{}.",
                                StringUtils.join(renderedPostSqls, ";"), jdbcUrl);
                        WriterUtil.executeSqls(conn, renderedPostSqls, jdbcUrl, dataBaseType);
                    } finally {
                        DBUtil.closeDBResources(null, null, conn);
                    }
                }
            }
        }

        public void destroy(Configuration originalConfig) {
        }

    }

    public static class Task {
        protected static final Logger LOG = LoggerFactory
                .getLogger(Task.class);

        protected DataBaseType dataBaseType;
        private static final String VALUE_HOLDER = "?";

        protected String username;
        protected String password;
        protected String jdbcUrl;
        protected String table;
        protected List<String> columns;
        protected List<String> preSqls;
        protected List<String> postSqls;
        protected int batchSize;
        protected int batchByteSize;
        protected int columnNumber = 0;
        protected TaskPluginCollector taskPluginCollector;

        // 批量写入遇到可恢复连接异常时的重连重试次数；0 表示关闭（回退到原有逐条写入行为）
        protected int writeRetryTimes = Constant.DEFAULT_WRITE_RETRY_TIMES;
        // 重连重试的基础间隔（毫秒），按指数退避递增
        protected long writeRetryIntervalMs = Constant.DEFAULT_WRITE_RETRY_INTERVAL_MS;
        // 当前生效的写连接；doBatchInsert 重连后会更新它，供 startWriteWithConnection 循环与收尾使用
        protected Connection currentWriteConnection;
        // 记录 task 配置，重连后用于重新初始化 session
        protected Configuration writerSliceConfig;

        // 作为日志显示信息时，需要附带的通用信息。比如信息所对应的数据库连接等信息，针对哪个表做的操作
        protected static String BASIC_MESSAGE;

        protected static String INSERT_OR_REPLACE_TEMPLATE;

        protected String writeRecordSql;
        protected String writeMode;
        protected boolean emptyAsNull;
        protected Triple<List<String>, List<Integer>, List<String>> resultSetMetaData;

        private int dumpRecordLimit = Constant.DEFAULT_DUMP_RECORD_LIMIT;
        private AtomicLong dumpRecordCount = new AtomicLong(0);

        public Task(DataBaseType dataBaseType) {
            this.dataBaseType = dataBaseType;
        }

        public void init(Configuration writerSliceConfig) {
            this.username = writerSliceConfig.getString(Key.USERNAME);
            this.password = writerSliceConfig.getString(Key.PASSWORD);
            this.jdbcUrl = writerSliceConfig.getString(Key.JDBC_URL);

            //ob10的处理
            if (this.jdbcUrl.startsWith(Constant.OB10_SPLIT_STRING)) {
                String[] ss = this.jdbcUrl.split(Constant.OB10_SPLIT_STRING_PATTERN);
                if (ss.length != 3) {
                    throw DataXException
                            .asDataXException(
                                    DBUtilErrorCode.JDBC_OB10_ADDRESS_ERROR, "JDBC OB10格式错误，请联系askdatax");
                }
                LOG.info("this is ob1_0 jdbc url.");
                this.username = ss[1].trim() + ":" + this.username;
                this.jdbcUrl = ss[2];
                LOG.info("this is ob1_0 jdbc url. user=" + this.username + " :url=" + this.jdbcUrl);
            }

            this.table = writerSliceConfig.getString(Key.TABLE);

            this.columns = writerSliceConfig.getList(Key.COLUMN, String.class);
            this.columnNumber = this.columns.size();

            this.preSqls = writerSliceConfig.getList(Key.PRE_SQL, String.class);
            this.postSqls = writerSliceConfig.getList(Key.POST_SQL, String.class);
            this.batchSize = writerSliceConfig.getInt(Key.BATCH_SIZE, Constant.DEFAULT_BATCH_SIZE);
            this.batchByteSize = writerSliceConfig.getInt(Key.BATCH_BYTE_SIZE, Constant.DEFAULT_BATCH_BYTE_SIZE);
            this.writeRetryTimes = Math.max(0, writerSliceConfig.getInt(Key.WRITE_RETRY_TIMES, Constant.DEFAULT_WRITE_RETRY_TIMES));
            this.writeRetryIntervalMs = Math.max(0L, writerSliceConfig.getLong(Key.WRITE_RETRY_INTERVAL_MS, Constant.DEFAULT_WRITE_RETRY_INTERVAL_MS));
            this.writerSliceConfig = writerSliceConfig;
            if (this.writeRetryTimes > 0) {
                LOG.info("批量写入连接异常重连重试已启用: writeRetryTimes={}, writeRetryIntervalMs={}ms",
                        this.writeRetryTimes, this.writeRetryIntervalMs);
            }

            writeMode = writerSliceConfig.getString(Key.WRITE_MODE, "INSERT");
            emptyAsNull = writerSliceConfig.getBool(Key.EMPTY_AS_NULL, true);
            INSERT_OR_REPLACE_TEMPLATE = writerSliceConfig.getString(Constant.INSERT_OR_REPLACE_TEMPLATE_MARK);
            this.writeRecordSql = String.format(INSERT_OR_REPLACE_TEMPLATE, this.table);

            BASIC_MESSAGE = String.format("jdbcUrl:[%s], table:[%s]",
                    this.jdbcUrl, this.table);
        }

        public void prepare(Configuration writerSliceConfig) {
            Connection connection = DBUtil.getConnection(this.dataBaseType,
                    this.jdbcUrl, username, password);

            try {
                DBUtil.dealWithSessionConfig(connection, writerSliceConfig,
                        this.dataBaseType, BASIC_MESSAGE);
                int tableNumber = writerSliceConfig.getInt(Constant.TABLE_NUMBER_MARK);
                if (tableNumber != 1) {
                    LOG.info("Begin to execute preSqls:[{}]. context info:{}.",
                            StringUtils.join(this.preSqls, ";"), BASIC_MESSAGE);
                    WriterUtil.executeSqls(connection, this.preSqls, BASIC_MESSAGE, dataBaseType);
                }
            } finally {
                DBUtil.closeDBResources(null, null, connection);
            }
        }

        public void startWriteWithConnection(RecordReceiver recordReceiver, TaskPluginCollector taskPluginCollector, Connection connection) {
            this.taskPluginCollector = taskPluginCollector;

            this.currentWriteConnection = connection;
            try {
                // 元数据查询和 SQL 构造失败时也要关闭连接。
                this.resultSetMetaData = DBUtil.getColumnMetaData(connection,
                        this.table, StringUtils.join(columnsForMetaProbe(), ","));
                calcWriteRecordSql();

                List<Record> writeBuffer = new ArrayList<Record>(this.batchSize);
                int bufferBytes = 0;
                Record record;
                while ((record = recordReceiver.getFromReader()) != null) {
                    if (record.getColumnNumber() != this.columnNumber) {
                        // 源头读取字段列数与目的表字段写入列数不相等，直接报错
                        throw DataXException
                                .asDataXException(
                                        DBUtilErrorCode.CONF_ERROR,
                                        String.format(
                                                "列配置信息有错误. 因为您配置的任务中，源头读取字段数:%s 与 目的表要写入的字段数:%s 不相等. 请检查您的配置并作出修改.",
                                                record.getColumnNumber(),
                                                this.columnNumber));
                    }

                    writeBuffer.add(record);
                    bufferBytes += record.getMemorySize();

                    if (writeBuffer.size() >= batchSize || bufferBytes >= batchByteSize) {
                        doBatchInsert(this.currentWriteConnection, writeBuffer);
                        writeBuffer.clear();
                        bufferBytes = 0;
                    }
                }
                if (!writeBuffer.isEmpty()) {
                    doBatchInsert(this.currentWriteConnection, writeBuffer);
                    writeBuffer.clear();
                    bufferBytes = 0;
                }
            } catch (Exception e) {
                throw DataXException.asDataXException(
                        DBUtilErrorCode.WRITE_DATA_ERROR, e);
            } finally {
                DBUtil.closeDBResources(null, null, this.currentWriteConnection);
            }
        }

        // TODO 改用连接池，确保每次获取的连接都是可用的（注意：连接可能需要每次都初始化其 session）
        public void startWrite(RecordReceiver recordReceiver,
                               Configuration writerSliceConfig,
                               TaskPluginCollector taskPluginCollector) {
            Connection connection = DBUtil.getConnection(this.dataBaseType,
                    this.jdbcUrl, username, password);
            try {
                DBUtil.dealWithSessionConfig(connection, writerSliceConfig,
                        this.dataBaseType, BASIC_MESSAGE);
            } catch (RuntimeException | Error e) {
                // 此时连接尚未交给 startWriteWithConnection。
                DBUtil.closeDBResources(null, null, connection);
                throw e;
            }
            startWriteWithConnection(recordReceiver, taskPluginCollector, connection);
        }


        public void post(Configuration writerSliceConfig) {
            int tableNumber = writerSliceConfig.getInt(
                    Constant.TABLE_NUMBER_MARK);

            boolean hasPostSql = (this.postSqls != null && this.postSqls.size() > 0);
            if (tableNumber == 1 || !hasPostSql) {
                return;
            }

            Connection connection = DBUtil.getConnection(this.dataBaseType,
                    this.jdbcUrl, username, password);

            try {
                LOG.info("Begin to execute postSqls:[{}]. context info:{}.",
                        StringUtils.join(this.postSqls, ";"), BASIC_MESSAGE);
                WriterUtil.executeSqls(connection, this.postSqls, BASIC_MESSAGE, dataBaseType);
            } finally {
                DBUtil.closeDBResources(null, null, connection);
            }
        }

        public void destroy(Configuration writerSliceConfig) {
        }

        protected void doBatchInsert(Connection connection, List<Record> buffer)
                throws SQLException {
            for (int attempt = 0; ; attempt++) {
                PreparedStatement preparedStatement = null;
                // 一旦发起 commit，事务可能已在服务端提交，结局未知，不能整批重试或逐条重写
                boolean commitAttempted = false;
                try {
                    connection.setAutoCommit(false);
                    preparedStatement = connection
                            .prepareStatement(this.writeRecordSql);

                    for (Record record : buffer) {
                        preparedStatement = fillPreparedStatement(
                                preparedStatement, record);
                        preparedStatement.addBatch();
                    }
                    preparedStatement.executeBatch();
                    commitAttempted = true;
                    connection.commit();
                    return;
                } catch (SQLException e) {
                    if (writeRetryTimes <= 0
                            || !(isRecoverableConnectionError(e) || isConnectionClosed(connection))) {
                        // 未开启重试或非连接级错误：保持原有回滚 + 逐条写入回退
                        LOG.warn("回滚此次写入, 采用每次写入一行方式提交. 因为:" + e.getMessage());
                        connection.rollback();
                        doOneInsert(connection, buffer);
                        return;
                    }
                    if (commitAttempted) {
                        // 提交阶段连接异常：结局未知，重试或逐条重写都可能重复写入，直接失败
                        throw DataXException.asDataXException(
                                DBUtilErrorCode.WRITE_DATA_ERROR,
                                "批量写入在提交阶段遇到连接异常, 事务最终状态未知, 为避免重复写入不做重试. 因为:" + e.getMessage(), e);
                    }
                    if (attempt >= writeRetryTimes) {
                        // 重试耗尽：直接失败，不在失效连接上逐条写入（避免整批静默记为脏数据）
                        throw e;
                    }
                    // 尚未 commit 的连接级失败：事务未提交，关闭旧连接由服务端回滚，重连后整批重试
                    LOG.warn("批量写入遇到可恢复的连接异常, 关闭失效连接并重连后重试({}/{}). 因为:{}",
                            attempt + 1, writeRetryTimes, e.getMessage());
                    DBUtil.closeDBResources(preparedStatement, connection);
                    preparedStatement = null;
                    sleepBeforeRetry(attempt + 1);
                    connection = createNewConnection();
                    // 先更新收尾要关闭的连接，再恢复 session。
                    this.currentWriteConnection = connection;
                    applySessionConfig(connection);
                } catch (Exception e) {
                    throw DataXException.asDataXException(
                            DBUtilErrorCode.WRITE_DATA_ERROR, e);
                } finally {
                    DBUtil.closeDBResources(preparedStatement, null);
                }
            }
        }

        /**
         * 连接是否已关闭。部分驱动把断连掩盖成普通 SQLException（如 S1009），
         * 连接关闭本身即连接级失败信号；关闭后回滚/逐条写入必然失败。插件可覆写。
         */
        protected boolean isConnectionClosed(Connection connection) {
            try {
                return connection == null || connection.isClosed();
            } catch (SQLException ignore) {
                return false;
            }
        }

        /**
         * 是否为可恢复的连接级异常（断开/读超时等）：JDBC 连接类异常或 SQLState 08*。
         * Oracle 驱动经 BatchUpdateException 的 nextException/cause 链传递底层异常，两条链都遍历（防环）。
         * 数据类错误（约束冲突等）不属此类，仍走逐条回退。插件可覆写。
         */
        protected boolean isRecoverableConnectionError(SQLException e) {
            Set<SQLException> visited = Collections
                    .newSetFromMap(new IdentityHashMap<SQLException, Boolean>());
            Deque<SQLException> pending = new LinkedList<SQLException>();
            pending.push(e);
            while (!pending.isEmpty()) {
                SQLException cur = pending.pop();
                if (cur == null || !visited.add(cur)) {
                    continue;
                }
                String sqlState = cur.getSQLState();
                if (cur instanceof SQLRecoverableException
                        || cur instanceof SQLTransientConnectionException
                        || cur instanceof SQLNonTransientConnectionException
                        || (sqlState != null && sqlState.startsWith("08"))) {
                    return true;
                }
                pending.push(cur.getNextException());
                if (cur.getCause() instanceof SQLException) {
                    pending.push((SQLException) cur.getCause());
                }
            }
            return false;
        }

        /**
         * 重建一条到目的库的连接。protected 便于测试注入与插件覆写；复用 DBUtil.getConnection 自带的建连重试。
         */
        protected Connection createNewConnection() {
            return DBUtil.getConnection(this.dataBaseType, this.jdbcUrl,
                    this.username, this.password);
        }

        /**
         * 重连后重新初始化 session（如 Oracle 的 alter session），与 startWrite 首次建连保持一致。插件可覆写。
         */
        protected void applySessionConfig(Connection connection) {
            if (this.writerSliceConfig != null) {
                DBUtil.dealWithSessionConfig(connection, this.writerSliceConfig,
                        this.dataBaseType, BASIC_MESSAGE);
            }
        }

        /**
         * 重连重试前的退避等待：基础间隔按 2 的幂递增，封顶 MAX_WRITE_RETRY_SLEEP_MS；间隔为 0 时不等待。插件可覆写。
         */
        protected void sleepBeforeRetry(int attempt) {
            long sleep = Math.min(
                    (long) (writeRetryIntervalMs * Math.pow(2, attempt - 1)),
                    Constant.MAX_WRITE_RETRY_SLEEP_MS);
            if (sleep <= 0) {
                return;
            }
            try {
                Thread.sleep(sleep);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }

        public boolean needToDumpRecord() {
            return dumpRecordCount.incrementAndGet() <= dumpRecordLimit;
        }

        public void doOneInsert(Connection connection, List<Record> buffer) {
            PreparedStatement preparedStatement = null;
            try {
                connection.setAutoCommit(true);
                preparedStatement = connection
                        .prepareStatement(this.writeRecordSql);

                for (Record record : buffer) {
                    try {
                        preparedStatement = fillPreparedStatement(
                                preparedStatement, record);
                        preparedStatement.execute();
                    } catch (SQLException e) {
                        if (needToDumpRecord()) {
                            LOG.warn("ERROR : record {}", record);
                            LOG.warn("Insert fatal error SqlState ={}, errorCode = {}, {}", e.getSQLState(), e.getErrorCode(), e);
                        }

                        this.taskPluginCollector.collectDirtyRecord(record, e);
                    } finally {
                        // 最后不要忘了关闭 preparedStatement
                        preparedStatement.clearParameters();
                    }
                }
            } catch (Exception e) {
                throw DataXException.asDataXException(
                        DBUtilErrorCode.WRITE_DATA_ERROR, e);
            } finally {
                DBUtil.closeDBResources(preparedStatement, null);
            }
        }

        // 直接使用了两个类变量：columnNumber,resultSetMetaData
        protected PreparedStatement fillPreparedStatement(PreparedStatement preparedStatement, Record record)
                throws SQLException {
            for (int i = 0; i < this.columnNumber; i++) {
                int columnSqltype = this.resultSetMetaData.getMiddle().get(i);
                String typeName = this.resultSetMetaData.getRight().get(i);
                preparedStatement = fillPreparedStatementColumnType(preparedStatement, i, columnSqltype, typeName, record.getColumn(i));
            }

            return preparedStatement;
        }

        protected PreparedStatement fillPreparedStatementColumnType(PreparedStatement preparedStatement, int columnIndex,
                                                                    int columnSqltype, String typeName, Column column) throws SQLException {
            java.util.Date utilDate;
            switch (columnSqltype) {
                case Types.CHAR:
                case Types.NCHAR:
                case Types.CLOB:
                case Types.NCLOB:
                case Types.VARCHAR:
                case Types.LONGVARCHAR:
                case Types.NVARCHAR:
                case Types.LONGNVARCHAR:
                    preparedStatement.setString(columnIndex + 1, column
                            .asString());
                    break;

                case Types.SMALLINT:
                case Types.INTEGER:
                case Types.BIGINT:
                case Types.NUMERIC:
                case Types.DECIMAL:
                case Types.FLOAT:
                case Types.REAL:
                case Types.DOUBLE:
                    String strValue = column.asString();
                    if (emptyAsNull && "".equals(strValue)) {
                        preparedStatement.setString(columnIndex + 1, null);
                    } else {
                        preparedStatement.setString(columnIndex + 1, strValue);
                    }
                    break;

                //tinyint is a little special in some database like mysql {boolean->tinyint(1)}
                case Types.TINYINT:
                    String tinyIntStrValue = column.asString();
                    Long longValue = (emptyAsNull && "".equals(tinyIntStrValue)) ? null : column.asLong();
                    if (null == longValue) {
                        preparedStatement.setString(columnIndex + 1, null);
                    } else {
                        preparedStatement.setString(columnIndex + 1, longValue.toString());
                    }
                    break;

                // for mysql bug, see http://bugs.mysql.com/bug.php?id=35115
                case Types.DATE:
                    if (typeName == null) {
                        typeName = this.resultSetMetaData.getRight().get(columnIndex);
                    }

                    if (typeName.equalsIgnoreCase("year")) {
                        if (column.asBigInteger() == null) {
                            preparedStatement.setString(columnIndex + 1, null);
                        } else {
                            preparedStatement.setInt(columnIndex + 1, column.asBigInteger().intValue());
                        }
                    } else {
                        java.sql.Date sqlDate = null;
                        try {
                            utilDate = column.asDate();
                        } catch (DataXException e) {
                            throw new SQLException(String.format(
                                    "Date 类型转换错误：[%s]", column));
                        }

                        if (null != utilDate) {
                            sqlDate = new java.sql.Date(utilDate.getTime());
                        }
                        preparedStatement.setDate(columnIndex + 1, sqlDate);
                    }
                    break;

                case Types.TIME:
                    java.sql.Time sqlTime = null;
                    try {
                        utilDate = column.asDate();
                    } catch (DataXException e) {
                        throw new SQLException(String.format(
                                "TIME 类型转换错误：[%s]", column));
                    }

                    if (null != utilDate) {
                        sqlTime = new java.sql.Time(utilDate.getTime());
                    }
                    preparedStatement.setTime(columnIndex + 1, sqlTime);
                    break;

                case Types.TIMESTAMP:
                    java.sql.Timestamp sqlTimestamp = null;
                    try {
                        utilDate = column.asDate();
                    } catch (DataXException e) {
                        throw new SQLException(String.format(
                                "TIMESTAMP 类型转换错误：[%s]", column));
                    }

                    if (null != utilDate) {
                        sqlTimestamp = new java.sql.Timestamp(
                                utilDate.getTime());
                        if (column instanceof DateColumn) {
                            DateColumn dateColumn = (DateColumn) column;
                            long nanos = dateColumn.getNanos();
                            if (dateColumn.getSubType() == DateColumn.DateType.DATETIME && nanos != 0) {
                                sqlTimestamp.setNanos((int) nanos);
                            }
                        }
                    }
                    preparedStatement.setTimestamp(columnIndex + 1, sqlTimestamp);
                    break;

                case Types.BINARY:
                case Types.VARBINARY:
                case Types.BLOB:
                case Types.LONGVARBINARY:
                    preparedStatement.setBytes(columnIndex + 1, column
                            .asBytes());
                    break;

                // warn: bit(1) -> Types.BIT 可使用setBoolean
                // warn: bit(>1) -> Types.VARBINARY 可使用setBytes
                case Types.BOOLEAN:
                case Types.BIT:
                    if (columnSqltype == Types.BOOLEAN || this.dataBaseType == DataBaseType.MySql
                            || this.dataBaseType == DataBaseType.MariaDB) {
                        String boolStrValue = column.asString();
                        Boolean value = (emptyAsNull && "".equals(boolStrValue)) ? null : column.asBoolean();
                        if (value == null) {
                            preparedStatement.setNull(columnIndex + 1, columnSqltype);
                        } else {
                            preparedStatement.setBoolean(columnIndex + 1, value);
                        }
                    } else {
                        preparedStatement.setString(columnIndex + 1, column.asString());
                    }
                    break;
                default:
                    if (fillCustomTypeColumn(preparedStatement, columnIndex, columnSqltype, typeName, column)) {
                        break;
                    }
                    throw DataXException
                            .asDataXException(
                                    DBUtilErrorCode.UNSUPPORTED_TYPE,
                                    String.format(
                                            "您的配置文件中的列配置信息有误. 因为DataX 不支持数据库写入这种字段类型. 字段名:[%s], 字段类型:[%d], 字段Java类型:[%s]. 请修改表中该字段的类型或者不同步该字段.",
                                            this.resultSetMetaData.getLeft()
                                                    .get(columnIndex),
                                            this.resultSetMetaData.getMiddle()
                                                    .get(columnIndex),
                                            this.resultSetMetaData.getRight()
                                                    .get(columnIndex)));
            }
            return preparedStatement;
        }

        /**
         * 供子类扩展数据库特有字段类型的写入（如 PostgreSQL 的 uuid/jsonb/数组/geometry）。
         * 返回 false 表示未处理该类型，沿用默认的不支持类型报错逻辑，其他数据库插件行为不变。
         */
        protected boolean fillCustomTypeColumn(PreparedStatement preparedStatement, int columnIndex,
                                               int columnSqlType, String typeName, Column column) throws SQLException {
            return false;
        }

        protected void calcWriteRecordSql() {
            if (hasCustomValueHolders()) {
                List<String> valueHolders = new ArrayList<String>(columnNumber);
                for (int i = 0; i < columns.size(); i++) {
                    String type = resultSetMetaData.getRight().get(i);
                    valueHolders.add(calcValueHolder(type));
                }

                boolean forceUseUpdate = false;
                //ob10的处理
                if (dataBaseType != null && dataBaseType == DataBaseType.MySql && OriginalConfPretreatmentUtil.isOB10(jdbcUrl)) {
                    forceUseUpdate = true;
                }

                INSERT_OR_REPLACE_TEMPLATE = WriterUtil.getWriteTemplate(columns, valueHolders, writeMode, dataBaseType, forceUseUpdate);
                writeRecordSql = String.format(INSERT_OR_REPLACE_TEMPLATE, this.table);
            }
        }

        /**
         * 元数据探测（select 列 from 表 where 1=2）使用的列名。默认原样；
         * 需要对关键字/特殊字符列名加引号的插件（如 SQL Server 的 [ ]）可覆写。
         * 不影响 this.columns 本身，写入 SQL 的列名仍由插件自行生成。
         */
        protected List<String> columnsForMetaProbe() {
            return this.columns;
        }

        /**
         * 供子类按目标列类型定制占位符（如 PostgreSQL 的 ?::type、DuckDB 的 CAST(? AS type)）。
         * 返回非 "?" 时，框架会按列重新生成写入模板（见 calcWriteRecordSql）。
         * 入参为目标列的 typeName；空串调用仅用于探测子类是否定制了占位符。
         */
        protected String calcValueHolder(String columnType) {
            return VALUE_HOLDER;
        }

        /** 子类定制了占位符时返回 true，触发按列重算写入模板 */
        protected boolean hasCustomValueHolders() {
            return !VALUE_HOLDER.equals(calcValueHolder(""));
        }
    }
}
