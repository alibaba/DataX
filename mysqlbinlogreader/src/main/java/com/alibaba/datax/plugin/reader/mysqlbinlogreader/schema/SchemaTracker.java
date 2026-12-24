package com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema;

import com.alibaba.datax.common.exception.DataXException;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import static com.alibaba.datax.plugin.reader.mysqlbinlogreader.config.MysqlBinlogReaderErrorCode.SCHEMA_MISMATCH;

/**
 * 表结构跟踪（技术方案 §4）：
 * - TABLE_MAP_EVENT 只有类型码没有列名 → information_schema 补列名（init 拉取 + stale 重拉）
 * - QUERY_EVENT 的 DDL 由 DdlApplier 按事件序更新缓存，不产数据行
 * - stale 兜底：列数与 TABLE_MAP 不一致时重拉校验，仍不一致任务失败（宁可失败不错列）
 */
public final class SchemaTracker {

    /** information_schema 拉取接口（Task 侧 JDBC 实现；单测注入内存实现）。 */
    public interface SchemaFetcher {
        /** 返回该表当前列定义（ORDINAL_POSITION 序）；表不存在返回 null。 */
        List<ColumnMeta> fetchColumns(String database, String table);
    }

    /** 一张表的运行期结构。 */
    public static final class TableSchema {
        private final List<ColumnMeta> columns;
        private boolean stale;

        TableSchema(List<ColumnMeta> columns) {
            this.columns = Collections.unmodifiableList(new ArrayList<ColumnMeta>(columns));
        }

        public List<ColumnMeta> getColumns() { return columns; }
        public int columnCount() { return columns.size(); }
        public boolean isStale() { return stale; }

        public int indexOf(String columnName) {
            for (int i = 0; i < columns.size(); i++) {
                if (columns.get(i).getName().equalsIgnoreCase(columnName)) {
                    return i;
                }
            }
            return -1;
        }
    }

    private final SchemaFetcher fetcher;
    /** db.table（小写键）→ 当前结构。读线程处理 DDL 后替换结构，已入队的行保留原列布局。 */
    private final Map<String, TableSchema> tables = new HashMap<String, TableSchema>();
    /** tableId → db.table。TABLE_MAP 每次刷新。 */
    private final Map<Long, String> tableIdMap = new HashMap<Long, String>();
    /** tableId → 最近 TABLE_MAP 的列数（对齐校验用）。 */
    private final Map<Long, Integer> tableIdColumnCount = new HashMap<Long, Integer>();
    /** MySQL collation ID → Java charset 名（TABLE_MAP 可选元数据给出 collation 时用）。 */
    private final Map<Integer, String> collationCharsets = new ConcurrentHashMap<Integer, String>();

    public SchemaTracker(SchemaFetcher fetcher) {
        this.fetcher = fetcher;
    }

    public static String key(String database, String table) {
        return (database + "." + table).toLowerCase();
    }

    /** init：预载正则命中的表。表不存在不报错（可能是过滤面覆盖未来新建表）。 */
    public void preload(String database, String table) {
        List<ColumnMeta> cols = fetcher.fetchColumns(database, table);
        if (cols != null) {
            tables.put(key(database, table), new TableSchema(cols));
        }
    }

    public TableSchema get(String database, String table) {
        return tables.get(key(database, table));
    }

    public void put(String database, String table, TableSchema schema) {
        tables.put(key(database, table), schema);
    }

    public void remove(String database, String table) {
        tables.remove(key(database, table));
    }

    public void rename(String fromDb, String fromTable, String toDb, String toTable) {
        TableSchema s = tables.remove(key(fromDb, fromTable));
        if (s != null) {
            tables.put(key(toDb, toTable), s);
        }
    }

    /**
     * TABLE_MAP 到达：绑定 tableId，校验列数；不一致 → stale 重拉兜底。
     * 返回该表结构（选中表才会调用本方法）。
     */
    public TableSchema onTableMap(long tableId, String database, String table, int columnCount) {
        tableIdMap.put(tableId, key(database, table));
        tableIdColumnCount.put(tableId, columnCount);

        TableSchema schema = tables.get(key(database, table));
        if (schema == null) {
            // init 后新建的表（DDL 未被跟踪到，如起点位于 CREATE 之后）
            schema = refetch(database, table);
            if (schema == null) {
                throw DataXException.asDataXException(SCHEMA_MISMATCH, String.format(
                        "表 [%s.%s] 在 information_schema 中不存在，无法解析列名.", database, table));
            }
        }
        if (schema.isStale() || schema.columnCount() != columnCount) {
            TableSchema fresh = refetch(database, table);
            if (fresh == null || fresh.columnCount() != columnCount) {
                throw DataXException.asDataXException(SCHEMA_MISMATCH, String.format(
                        "表 [%s.%s] 的结构与 binlog TABLE_MAP 不一致（事件列数 %d，当前库 %s）. "
                                + "窗口内存在未能跟踪的 DDL，为保证列对齐正确性任务失败.",
                        database, table, columnCount,
                        fresh == null ? "表不存在" : "列数 " + fresh.columnCount()));
            }
            schema = fresh;
        }
        return schema;
    }

    private TableSchema refetch(String database, String table) {
        List<ColumnMeta> cols = fetcher.fetchColumns(database, table);
        if (cols == null) {
            return null;
        }
        TableSchema schema = new TableSchema(cols);
        tables.put(key(database, table), schema);
        return schema;
    }

    /** 标记 stale（DDL 解析失败/unsupported 时）。 */
    public void markStale(String database, String table) {
        TableSchema s = tables.get(key(database, table));
        if (s != null) {
            s.stale = true;
        }
    }

    public String tableKeyById(long tableId) {
        return tableIdMap.get(tableId);
    }

    /** 已缓存表键快照（DDL 失败时按库标 stale 用）。 */
    public java.util.Set<String> knownKeys() {
        return new java.util.HashSet<String>(tables.keySet());
    }

    public void registerCollationCharset(int collationId, String charsetName) {
        collationCharsets.put(collationId, charsetName);
    }

    public String charsetOfCollation(int collationId) {
        return collationCharsets.get(collationId);
    }

    /** 按列元数据解析 Java charset；不支持的 charset 报 SCHEMA_MISMATCH。 */
    public static Charset resolveCharset(ColumnMeta meta) {
        String cs = meta.getCharset();
        if (cs == null || "binary".equalsIgnoreCase(cs)) {
            return null; // 二进制列
        }
        String javaName = mysqlCharsetToJava(cs);
        try {
            return Charset.forName(javaName);
        } catch (Exception e) {
            throw DataXException.asDataXException(SCHEMA_MISMATCH, String.format(
                    "列 [%s] 的字符集 [%s] 无法映射为 Java charset.", meta.getName(), cs));
        }
    }

    static String mysqlCharsetToJava(String mysqlCharset) {
        String c = mysqlCharset.toLowerCase();
        if (c.startsWith("utf8")) {
            return "UTF-8"; // utf8/utf8mb3/utf8mb4
        }
        if (c.equals("latin1")) {
            return "ISO-8859-1";
        }
        if (c.equals("ascii") || c.equals("us-ascii")) {
            return "US-ASCII";
        }
        if (c.equals("gbk") || c.equals("gb2312") || c.equals("gb18030")) {
            return c.toUpperCase();
        }
        if (c.equals("big5")) {
            return "Big5";
        }
        if (c.equals("sjis") || c.equals("shift_jis")) {
            return "Shift_JIS";
        }
        if (c.equals("eucjpms") || c.equals("ujis")) {
            return "EUC-JP";
        }
        if (c.equals("euckr")) {
            return "EUC-KR";
        }
        if (c.equals("ucs2") || c.equals("utf16")) {
            return "UTF-16BE";
        }
        if (c.equals("utf16le")) {
            return "UTF-16LE";
        }
        if (c.equals("utf32")) {
            return "UTF-32BE";
        }
        return mysqlCharset; // 其余尝试同名 Java charset，失败在 resolveCharset 报错
    }
}