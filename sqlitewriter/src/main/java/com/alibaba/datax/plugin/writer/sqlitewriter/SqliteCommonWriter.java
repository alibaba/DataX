package com.alibaba.datax.plugin.writer.sqlitewriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.alibaba.datax.plugin.rdbms.writer.Constant;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

import com.alibaba.datax.common.element.Record;

/**
 * SQLite 写入扩展：把 SQLITE_BUSY/SQLITE_LOCKED 当作可恢复的锁竞争，整批退避重试。
 *
 * <p>背景（sqlite-jdbc 3.55.0.0 实测）：</p>
 * <ul>
 * <li>SQLite 写锁是文件级的：任一连接持写事务时，其他连接写入报
 *     {@code [SQLITE_BUSY] The database file is locked}；</li>
 * <li>busy_timeout 只覆盖语句内部的锁等待；框架逐批 commit，批与批之间锁可能
 *     被其他 task 抢走，语句在拿到锁之前仍可能立刻 BUSY；</li>
 * <li>SQLiteException 的 SQLState 为 null、也不是 SQLTransientException，
 *     父类 isRecoverableConnectionError 判不出来，会走逐条回退并把 BUSY 行记成脏数据——
 *     对锁冲突这是静默丢数据，必须拦下。</li>
 * </ul>
 *
 * <p>处理：覆写 {@link #isRecoverableConnectionError}，按 xerial 的 resultCode
 * （5=SQLITE_BUSY、6=SQLITE_LOCKED）识别锁冲突，交给父类既有的
 * 「关连接重连 + 指数退避 + 整批重试」通道；重试耗尽父类直接抛异常终止作业，
 * 不会把未写入的批记成脏数据。重试次数/间隔沿用 writeRetryTimes/writeRetryIntervalMs 配置。</p>
 */
public class SqliteCommonWriter {

    /** org.sqlite.SQLiteErrorCode.SQLITE_BUSY.resultCode */
    static final int SQLITE_BUSY = 5;
    /** org.sqlite.SQLiteErrorCode.SQLITE_LOCKED.resultCode */
    static final int SQLITE_LOCKED = 6;

    public static class Task extends CommonRdbmsWriter.Task {

        public Task(DataBaseType dataBaseType) {
            super(dataBaseType);
        }

        @Override
        protected boolean isRecoverableConnectionError(SQLException e) {
            if (super.isRecoverableConnectionError(e)) {
                return true;
            }
            return isLockConflict(e);
        }

        /**
         * 锁冲突判定：xerial 把 SQLite 原生错误码放在 getErrorCode()（SQLState 恒为 null）。
         * 遍历 cause/nextException 链（防环），与父类同口径。
         */
        static boolean isLockConflict(SQLException e) {
            java.util.Set<SQLException> visited = java.util.Collections
                    .newSetFromMap(new java.util.IdentityHashMap<SQLException, Boolean>());
            java.util.Deque<SQLException> pending = new java.util.LinkedList<SQLException>();
            pending.push(e);
            while (!pending.isEmpty()) {
                SQLException cur = pending.pop();
                if (cur == null || !visited.add(cur)) {
                    continue;
                }
                int code = cur.getErrorCode();
                if (code == SQLITE_BUSY || code == SQLITE_LOCKED) {
                    return true;
                }
                pending.push(cur.getNextException());
                if (cur.getCause() instanceof SQLException) {
                    pending.push((SQLException) cur.getCause());
                }
            }
            return false;
        }
    }
}