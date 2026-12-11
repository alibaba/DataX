package com.alibaba.datax.plugin.writer.sqlserverwriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SqlServerWriter upsert(writeMode=upsert)纯逻辑单元测试：配置校验与 MERGE INTO 模板生成，
 * 不依赖数据库连接。Task 侧 SQL 路由见 SqlServerWriterTaskTest，真实落库见集成测试。
 * 配置键：uniqueIndexColumn(一维)/uniqueIndexColumns(二维)、updateColumn、conflictMode 必填。
 */
public class SqlServerWriterUpsertTest {

    private static final List<String> COLUMNS = Arrays.asList("id", "name", "score");
    private static final List<String> HOLDERS = Arrays.asList("?", "?", "?");
    private static final List<List<String>> ONE_GROUP =
            Collections.<List<String>>singletonList(Collections.singletonList("id"));

    private static Configuration conf(String json) {
        return Configuration.from("{"
                + "\"column\":[\"id\",\"name\",\"score\"],"
                + "\"writeMode\":\"upsert\""
                + (json == null || json.isEmpty() ? "" : "," + json)
                + "}");
    }

    // ---------- 配置校验 ----------

    @Test
    @DisplayName("校验：upsert 必须配置 uniqueIndexColumn(s)")
    public void upsertRequiresUniqueIndexColumn() {
        DataXException e = assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.validateUpsertConf(conf("\"conflictMode\":\"replace\"")));
        assertTrue(e.getMessage().contains("uniqueIndexColumn"), e.getMessage());
    }

    @Test
    @DisplayName("校验：conflictMode 必填，仅支持 replace/ignore，大小写不敏感")
    public void conflictModeRequiredAndValidated() {
        DataXException missing = assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.validateUpsertConf(conf("\"uniqueIndexColumn\":[\"id\"]")));
        assertTrue(missing.getMessage().contains("conflictMode"), missing.getMessage());

        SqlServerWriterUtil.validateUpsertConf(conf("\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"REPLACE\""));
        SqlServerWriterUtil.validateUpsertConf(conf("\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"ignore\""));
        assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.validateUpsertConf(conf("\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"reject\"")));
    }

    @Test
    @DisplayName("校验：uniqueIndexColumn 必须是 column 的子集且不允许重复")
    public void uniqueIndexColumnValidated() {
        assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.validateUpsertConf(conf("\"uniqueIndexColumn\":[\"ghost\"],\"conflictMode\":\"replace\"")));
        assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.validateUpsertConf(conf("\"uniqueIndexColumn\":[\"id\",\"ID\"],\"conflictMode\":\"replace\"")));
    }

    @Test
    @DisplayName("校验：uniqueIndexColumn 与 uniqueIndexColumns 互斥，二维形态每组都校验")
    public void flatAndNestedAreExclusive() {
        assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.validateUpsertConf(conf(
                        "\"uniqueIndexColumn\":[\"id\"],\"uniqueIndexColumns\":[[\"name\"]],\"conflictMode\":\"replace\"")));
        // 二维：多组唯一键
        SqlServerWriterUtil.validateUpsertConf(conf(
                "\"uniqueIndexColumns\":[[\"id\"],[\"name\",\"score\"]],\"conflictMode\":\"replace\""));
        // 二维组内列越界 / 空组 / 混合形态都要报错
        assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.validateUpsertConf(conf(
                        "\"uniqueIndexColumns\":[[\"ghost\"]],\"conflictMode\":\"replace\"")));
        assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.validateUpsertConf(conf(
                        "\"uniqueIndexColumns\":[[]],\"conflictMode\":\"replace\"")));
        assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.validateUpsertConf(conf(
                        "\"uniqueIndexColumns\":[\"id\",[\"name\"]],\"conflictMode\":\"replace\"")));
    }

    @Test
    @DisplayName("校验：updateColumn 必须是 column 的子集且不允许重复")
    public void updateColumnValidated() {
        assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.validateUpsertConf(conf(
                        "\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"replace\",\"updateColumn\":[\"ghost\"]")));
        assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.validateUpsertConf(conf(
                        "\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"replace\",\"updateColumn\":[\"name\",\"NAME\"]")));
    }

    @Test
    @DisplayName("校验：column=* 时子集约束延迟到预处理展开后复核")
    public void wildcardColumnDefersSubsetCheck() {
        Configuration config = Configuration.from("{\"column\":[\"*\"],\"writeMode\":\"upsert\","
                + "\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"replace\"}");
        SqlServerWriterUtil.validateUpsertConf(config);
    }

    // ---------- 模板生成 ----------

    @Test
    @DisplayName("模板：replace 更新全部非匹配列；HOLDLOCK、无 FROM、结尾分号")
    public void replaceUpdatesAllNonKeyColumns() {
        String sql = SqlServerWriterUtil.buildUpsertTemplate(COLUMNS, HOLDERS, ONE_GROUP, null, "replace");
        assertEquals("MERGE INTO %s WITH (HOLDLOCK) t\n"
                + "USING (SELECT ? AS v1, ? AS v2, ? AS v3) s\n"
                + "ON (t.id = s.v1)\n"
                + "WHEN MATCHED THEN UPDATE SET t.name = s.v2, t.score = s.v3\n"
                + "WHEN NOT MATCHED THEN INSERT (id, name, score) VALUES (s.v1, s.v2, s.v3);", sql);
        assertEquals(3, count(sql, "?"), "每个占位符只应出现一次，绑定顺序与 column 一致");
        assertFalse(sql.contains("FROM dual"), "SQL Server 没有 dual");
        assertTrue(sql.endsWith(";"), "T-SQL 要求 MERGE 语句以分号结束");
    }

    @Test
    @DisplayName("模板：conflictMode=ignore 只保留 WHEN NOT MATCHED")
    public void ignoreOmitsWhenMatched() {
        String sql = SqlServerWriterUtil.buildUpsertTemplate(COLUMNS, HOLDERS, ONE_GROUP, null, "ignore");
        assertFalse(sql.contains("WHEN MATCHED"), sql);
        assertTrue(sql.contains("WHEN NOT MATCHED THEN INSERT (id, name, score) VALUES (s.v1, s.v2, s.v3);"), sql);
    }

    @Test
    @DisplayName("模板：显式 updateColumn 只更新指定列，匹配列自动剔除")
    public void explicitUpdateColumn() {
        String sql = SqlServerWriterUtil.buildUpsertTemplate(COLUMNS, HOLDERS, ONE_GROUP,
                Arrays.asList("id", "score"), "replace");
        assertTrue(sql.contains("WHEN MATCHED THEN UPDATE SET t.score = s.v3\n"), sql);
        assertFalse(sql.contains("t.name = s.v2"), sql);
        assertFalse(sql.contains("UPDATE SET t.id"), sql);
    }

    @Test
    @DisplayName("模板：多组唯一键 ON 用 OR 连接，缺省更新列剔除全部组的匹配列")
    public void multipleUniqueGroupsJoinedWithOr() {
        List<List<String>> groups = Arrays.asList(
                Collections.singletonList("id"),
                Arrays.asList("name", "score"));
        String sql = SqlServerWriterUtil.buildUpsertTemplate(
                Arrays.asList("id", "name", "score", "memo"),
                Arrays.asList("?", "?", "?", "?"), groups, null, "replace");
        assertTrue(sql.contains("ON ((t.id = s.v1) OR (t.name = s.v2 AND t.score = s.v3))"), sql);
        assertTrue(sql.contains("WHEN MATCHED THEN UPDATE SET t.memo = s.v4\n"), sql);
    }

    @Test
    @DisplayName("模板：没有可更新的列时省略 WHEN MATCHED，命中保持原值")
    public void noUpdatableColumnsOmitsWhenMatched() {
        String sql = SqlServerWriterUtil.buildUpsertTemplate(
                Collections.singletonList("id"), Collections.singletonList("?"),
                ONE_GROUP, null, "replace");
        assertFalse(sql.contains("WHEN MATCHED"), sql);
        assertTrue(sql.endsWith("WHEN NOT MATCHED THEN INSERT (id) VALUES (s.v1);"), sql);
    }

    @Test
    @DisplayName("模板：复合匹配列用 AND 连接")
    public void compositeOnClause() {
        String sql = SqlServerWriterUtil.buildUpsertTemplate(COLUMNS, HOLDERS,
                Collections.<List<String>>singletonList(Arrays.asList("id", "name")), null, "replace");
        assertTrue(sql.contains("ON (t.id = s.v1 AND t.name = s.v2)"), sql);
        assertTrue(sql.contains("WHEN MATCHED THEN UPDATE SET t.score = s.v3"), sql);
    }

    @Test
    @DisplayName("模板：非法 conflictMode / 缺失匹配列 / 缺失 conflictMode 直接报错")
    public void templateRejectsBadInput() {
        assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.buildUpsertTemplate(COLUMNS, HOLDERS, ONE_GROUP, null, "reject"));
        assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.buildUpsertTemplate(COLUMNS, HOLDERS, null, null, "replace"));
        assertThrows(DataXException.class,
                () -> SqlServerWriterUtil.buildUpsertTemplate(COLUMNS, HOLDERS, ONE_GROUP, null, null));
    }

    // ---------- 关键字/空白列名转义 ----------

    @Test
    @DisplayName("转义：关键字与含空白列名加 [ ]，普通列名与已转义列名原样保留")
    public void translateColumnNameRules() {
        assertEquals("[key]", SqlServerWriterUtil.translateColumnName("key"));
        assertEquals("[KEY]", SqlServerWriterUtil.translateColumnName("KEY"));
        assertEquals("[order]", SqlServerWriterUtil.translateColumnName("order"));
        assertEquals("[col 1]", SqlServerWriterUtil.translateColumnName("col 1"));
        assertEquals("name", SqlServerWriterUtil.translateColumnName("name"));
        assertEquals("[col 1]", SqlServerWriterUtil.translateColumnName("[col 1]"));
    }

    @Test
    @DisplayName("模板：关键字列在 ON/UPDATE SET/INSERT 三处都转义，源别名不受影响")
    public void keywordColumnsEscapedInTemplate() {
        String sql = SqlServerWriterUtil.buildUpsertTemplate(
                Arrays.asList("key", "col 1"), Arrays.asList("?", "?"),
                Collections.<List<String>>singletonList(Collections.singletonList("key")), null, "replace");
        assertTrue(sql.contains("ON (t.[key] = s.v1)"), sql);
        assertTrue(sql.contains("WHEN MATCHED THEN UPDATE SET t.[col 1] = s.v2"), sql);
        assertTrue(sql.contains("WHEN NOT MATCHED THEN INSERT ([key], [col 1]) VALUES (s.v1, s.v2);"), sql);
    }

    private static int count(String s, String needle) {
        int c = 0;
        for (int i = s.indexOf(needle); i >= 0; i = s.indexOf(needle, i + needle.length())) {
            c++;
        }
        return c;
    }
}