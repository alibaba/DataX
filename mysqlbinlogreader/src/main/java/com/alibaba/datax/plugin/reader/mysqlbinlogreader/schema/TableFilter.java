package com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * 库/表正则过滤 + Map 缓存（参数篇 §4.1）。
 * 高频路径（每个 ROWS_EVENT）只查 Map，miss 才跑正则并回填。
 * 键空间受实例库表数约束天然有界，不加 LRU。
 */
public final class TableFilter {

    private final List<Pattern> databasePatterns;
    private final List<Pattern> tablePatterns;

    private final ConcurrentHashMap<String, Boolean> dbCache = new ConcurrentHashMap<String, Boolean>();
    private final ConcurrentHashMap<String, Boolean> tableCache = new ConcurrentHashMap<String, Boolean>();

    public TableFilter(List<Pattern> databasePatterns, List<Pattern> tablePatterns) {
        this.databasePatterns = databasePatterns;
        this.tablePatterns = tablePatterns;
    }

    /** 库名是否命中 database 正则（整串匹配）。 */
    public boolean matchDatabase(String database) {
        Boolean hit = dbCache.get(database);
        if (hit == null) {
            hit = anyMatches(databasePatterns, database);
            dbCache.put(database, hit);
        }
        return hit;
    }

    /** db.table 是否选中：库命中且表命中，两级缓存。 */
    public boolean matchTable(String database, String table) {
        String full = database + "." + table;
        Boolean hit = tableCache.get(full);
        if (hit == null) {
            hit = matchDatabase(database) && anyMatches(tablePatterns, table);
            tableCache.put(full, hit);
        }
        return hit;
    }

    private static boolean anyMatches(List<Pattern> patterns, String value) {
        for (Pattern p : patterns) {
            if (p.matcher(value).matches()) {
                return true;
            }
        }
        return false;
    }
}