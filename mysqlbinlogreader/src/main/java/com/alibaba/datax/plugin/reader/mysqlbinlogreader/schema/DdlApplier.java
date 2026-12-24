package com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema;

import com.alibaba.druid.DbType;
import com.alibaba.druid.sql.SQLUtils;
import com.alibaba.druid.sql.ast.SQLExpr;
import com.alibaba.druid.sql.ast.SQLName;
import com.alibaba.druid.sql.ast.SQLStatement;
import com.alibaba.druid.sql.ast.expr.SQLIdentifierExpr;
import com.alibaba.druid.sql.ast.expr.SQLPropertyExpr;
import com.alibaba.druid.sql.ast.statement.SQLAlterTableAddColumn;
import com.alibaba.druid.sql.ast.statement.SQLAlterTableDropColumnItem;
import com.alibaba.druid.sql.ast.statement.SQLAlterTableItem;
import com.alibaba.druid.sql.ast.statement.SQLAlterTableStatement;
import com.alibaba.druid.sql.ast.statement.SQLColumnDefinition;
import com.alibaba.druid.sql.ast.statement.SQLCreateTableStatement;
import com.alibaba.druid.sql.ast.statement.SQLDropTableStatement;
import com.alibaba.druid.sql.ast.statement.SQLExprTableSource;
import com.alibaba.druid.sql.ast.statement.SQLTruncateStatement;
import com.alibaba.druid.sql.dialect.mysql.ast.statement.MySqlAlterTableChangeColumn;
import com.alibaba.druid.sql.dialect.mysql.ast.statement.MySqlAlterTableModifyColumn;
import com.alibaba.druid.sql.dialect.mysql.ast.statement.MySqlRenameTableStatement;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * QUERY_EVENT 里的 DDL → SchemaTracker 缓存变更（技术方案 §4.2）。
 * 只处理选中库的 DDL；解析失败或 unsupported AST → 相关表标 stale（不猜，§4.3 兜底）。
 * 不产生任何数据行。
 */
public final class DdlApplier {

    private static final Logger LOG = LoggerFactory.getLogger(DdlApplier.class);

    private final SchemaTracker tracker;
    private final TableFilter filter;

    public DdlApplier(SchemaTracker tracker, TableFilter filter) {
        this.tracker = tracker;
        this.filter = filter;
    }

    /**
     * @param defaultDatabase QUERY_EVENT 携带的会话库（无库名限定的 DDL 归属它）
     * @param sql             QUERY_EVENT 原文
     */
    public void apply(String defaultDatabase, String sql) {
        String trimmed = sql.trim();
        String upper = trimmed.toUpperCase();
        // 事务控制语句不是 DDL
        if (upper.equals("BEGIN") || upper.equals("COMMIT") || upper.startsWith("COMMIT")) {
            return;
        }
        if (!looksLikeDdl(upper)) {
            return; // SAVEPOINT/SET/INSERT...SELECT 的语句头等，不影响结构
        }

        List<SQLStatement> statements;
        try {
            statements = SQLUtils.parseStatements(trimmed, DbType.mysql);
        } catch (Exception e) {
            LOG.warn("DDL 解析失败，标记库 [{}] 已缓存表 stale，走重拉兜底：{}", defaultDatabase, abbreviate(sql));
            markDatabaseStale(defaultDatabase);
            return;
        }

        for (SQLStatement stmt : statements) {
            try {
                applyStatement(defaultDatabase, stmt);
            } catch (Exception e) {
                LOG.warn("DDL 应用失败，标记库 [{}] 已缓存表 stale：{}（{}）", defaultDatabase, abbreviate(sql), e.getMessage());
                markDatabaseStale(defaultDatabase);
            }
        }
    }

    private static boolean looksLikeDdl(String upper) {
        return upper.startsWith("ALTER") || upper.startsWith("CREATE") || upper.startsWith("DROP")
                || upper.startsWith("RENAME") || upper.startsWith("TRUNCATE");
    }

    private void applyStatement(String defaultDb, SQLStatement stmt) {
        if (stmt instanceof SQLAlterTableStatement) {
            applyAlter(defaultDb, (SQLAlterTableStatement) stmt);
        } else if (stmt instanceof SQLCreateTableStatement) {
            SQLCreateTableStatement create = (SQLCreateTableStatement) stmt;
            String[] dbTable = resolveName(defaultDb, create.getName());
            if (dbTable != null && filter.matchDatabase(dbTable[0])) {
                // 结构以 information_schema 为准（含默认值/生成列等 AST 难以完整还原的细节）
                tracker.remove(dbTable[0], dbTable[1]); // 若旧缓存存在（IF NOT EXISTS 重放）先失效
                tracker.markStale(dbTable[0], dbTable[1]);
                // CREATE 的表在首个 TABLE_MAP 到达时经 onTableMap 拉取，无需在此建列
            }
        } else if (stmt instanceof SQLDropTableStatement) {
            for (SQLExprTableSource source : ((SQLDropTableStatement) stmt).getTableSources()) {
                String[] dbTable = resolveName(defaultDb, source.getName());
                if (dbTable != null) {
                    tracker.remove(dbTable[0], dbTable[1]);
                }
            }
        } else if (stmt instanceof SQLTruncateStatement) {
            // truncate 不产生行事件，结构不变，无需处理
        } else if (stmt instanceof MySqlRenameTableStatement) {
            for (MySqlRenameTableStatement.Item item : ((MySqlRenameTableStatement) stmt).getItems()) {
                String[] from = resolveName(defaultDb, item.getName());
                String[] to = resolveName(defaultDb, item.getTo());
                if (from != null && to != null) {
                    tracker.rename(from[0], from[1], to[0], to[1]);
                }
            }
        } else {
            // CREATE INDEX / CREATE DATABASE / DROP INDEX 等：不改变列结构；
            // 但保守起见对无法归类的 DDL 标 stale
            LOG.warn("未识别的 DDL 类型 [{}]，按库 [{}] 标记 stale 走重拉兜底.",
                    stmt.getClass().getSimpleName(), defaultDb);
            markDatabaseStale(defaultDb);
        }
    }

    private void applyAlter(String defaultDb, SQLAlterTableStatement alter) {
        String[] dbTable = resolveName(defaultDb, alter.getName());
        if (dbTable == null || !filter.matchTable(dbTable[0], dbTable[1])) {
            return; // 未选中表的 DDL 不影响输出（但若投影为 * 也不含它）
        }
        SchemaTracker.TableSchema schema = tracker.get(dbTable[0], dbTable[1]);
        if (schema == null || schema.isStale()) {
            return; // 等下一个 TABLE_MAP 拉取完整结构
        }
        List<ColumnMeta> columns = new ArrayList<ColumnMeta>(schema.getColumns());

        for (SQLAlterTableItem item : alter.getItems()) {
            if (item instanceof SQLAlterTableAddColumn) {
                SQLAlterTableAddColumn add = (SQLAlterTableAddColumn) item;
                for (SQLColumnDefinition def : add.getColumns()) {
                    ColumnMeta meta = fromDefinition(def, def.isPrimaryKey());
                    if (add.isFirst()) {
                        columns.add(0, meta);
                    } else if (add.getAfterColumn() != null) {
                        int idx = indexOfName(columns, unquote(add.getAfterColumn().getSimpleName()));
                        if (idx < 0) {
                            tracker.markStale(dbTable[0], dbTable[1]);
                            return;
                        }
                        columns.add(idx + 1, meta);
                    } else {
                        columns.add(meta);
                    }
                }
            } else if (item instanceof SQLAlterTableDropColumnItem) {
                for (SQLName name : ((SQLAlterTableDropColumnItem) item).getColumns()) {
                    int idx = indexOfName(columns, unquote(name.getSimpleName()));
                    if (idx < 0) {
                        tracker.markStale(dbTable[0], dbTable[1]);
                        return;
                    }
                    columns.remove(idx);
                }
            } else if (item instanceof MySqlAlterTableChangeColumn) {
                MySqlAlterTableChangeColumn change = (MySqlAlterTableChangeColumn) item;
                int idx = indexOfName(columns, unquote(change.getColumnName().getSimpleName()));
                if (idx < 0) {
                    tracker.markStale(dbTable[0], dbTable[1]);
                    return;
                }
                ColumnMeta old = columns.get(idx);
                ColumnMeta fresh = fromDefinition(change.getNewColumnDefinition(), old.isPrimaryKey());
                columns.set(idx, fresh);
                int after = positionOf(columns, change.getAfterColumn(), change.isFirst());
                if (after >= 0) {
                    columns.remove(idx);
                    columns.add(after > idx ? after - 1 : after, fresh);
                }
            } else if (item instanceof MySqlAlterTableModifyColumn) {
                MySqlAlterTableModifyColumn modify = (MySqlAlterTableModifyColumn) item;
                SQLColumnDefinition def = modify.getNewColumnDefinition();
                int idx = indexOfName(columns, unquote(def.getName().getSimpleName()));
                if (idx < 0) {
                    tracker.markStale(dbTable[0], dbTable[1]);
                    return;
                }
                ColumnMeta fresh = fromDefinition(def, columns.get(idx).isPrimaryKey());
                columns.set(idx, fresh);
                int after = positionOf(columns, modify.getAfterColumn(), modify.isFirst());
                if (after >= 0) {
                    columns.remove(idx);
                    columns.add(after > idx ? after - 1 : after, fresh);
                }
            } else {
                // ADD INDEX / DROP PRIMARY KEY / RENAME COLUMN(8.0) / 分区操作等：
                // 不改列名序的忽略成本高、判错风险大 → 一律 stale 兜底
                tracker.markStale(dbTable[0], dbTable[1]);
                return;
            }
        }
        tracker.put(dbTable[0], dbTable[1], new SchemaTracker.TableSchema(columns));
    }

    private static int positionOf(List<ColumnMeta> columns, SQLExpr afterColumn, boolean first) {
        if (first) {
            return 0;
        }
        if (afterColumn != null) {
            int idx = indexOfName(columns, unquote(afterColumn.toString()));
            return idx >= 0 ? idx + 1 : -1;
        }
        return -1;
    }

    private static ColumnMeta fromDefinition(SQLColumnDefinition def, boolean pk) {
        String name = unquote(def.getName().getSimpleName());
        String dataType = def.getDataType() == null ? "" : def.getDataType().getName();
        StringBuilder columnType = new StringBuilder(dataType);
        if (def.getDataType() != null && !def.getDataType().getArguments().isEmpty()) {
            columnType.append("(");
            for (int i = 0; i < def.getDataType().getArguments().size(); i++) {
                if (i > 0) {
                    columnType.append(",");
                }
                columnType.append(def.getDataType().getArguments().get(i));
            }
            columnType.append(")");
        }
        if (def.getDataType() instanceof com.alibaba.druid.sql.ast.SQLDataTypeImpl
                && ((com.alibaba.druid.sql.ast.SQLDataTypeImpl) def.getDataType()).isUnsigned()) {
            columnType.append(" unsigned");
        }
        String charset = null;
        if (def.getCharsetExpr() != null) {
            charset = unquote(def.getCharsetExpr().toString());
        }
        return new ColumnMeta(name, dataType, columnType.toString(), charset, pk);
    }

    private void markDatabaseStale(String database) {
        // 无法定位具体表时把该库已缓存的表全部标 stale（重拉按表触发，代价可控）
        for (String key : tracker.knownKeys()) {
            if (key.startsWith(database.toLowerCase() + ".")) {
                String[] parts = key.split("\\.", 2);
                tracker.markStale(parts[0], parts[1]);
            }
        }
    }

    /** db.table 解析：带库名限定用之，否则归会话库；无法识别返回 null。 */
    static String[] resolveName(String defaultDb, SQLName name) {
        if (name instanceof SQLPropertyExpr) {
            SQLPropertyExpr prop = (SQLPropertyExpr) name;
            return new String[]{unquote(prop.getOwnerName()), unquote(prop.getName())};
        }
        if (name instanceof SQLIdentifierExpr) {
            if (defaultDb == null || defaultDb.isEmpty()) {
                return null;
            }
            return new String[]{defaultDb, unquote(name.getSimpleName())};
        }
        if (name != null) {
            String simple = unquote(name.getSimpleName());
            int dot = simple.indexOf('.');
            if (dot > 0) {
                return new String[]{unquote(simple.substring(0, dot)), unquote(simple.substring(dot + 1))};
            }
            if (defaultDb != null && !defaultDb.isEmpty()) {
                return new String[]{defaultDb, simple};
            }
        }
        return null;
    }

    static String unquote(String s) {
        if (s == null) {
            return null;
        }
        String t = s.trim();
        if (t.length() >= 2 && (t.charAt(0) == '`' && t.charAt(t.length() - 1) == '`'
                || t.charAt(0) == '"' && t.charAt(t.length() - 1) == '"')) {
            return t.substring(1, t.length() - 1);
        }
        return t;
    }

    private static int indexOfName(List<ColumnMeta> columns, String name) {
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).getName().equalsIgnoreCase(name)) {
                return i;
            }
        }
        return -1;
    }

    private static String abbreviate(String sql) {
        return sql.length() > 200 ? sql.substring(0, 200) + "..." : sql;
    }
}