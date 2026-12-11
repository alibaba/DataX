package com.alibaba.datax.plugin.writer.oraclewriter;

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
 * OracleWriter merge(writeMode=merge)纯逻辑单元测试：配置校验与 MERGE INTO 模板生成，
 * 不依赖数据库连接。Task 侧 SQL 路由见 OracleWriterTaskTest，真实落库见集成测试。
 */
public class OracleWriterMergeTest {

    private static final List<String> COLUMNS = Arrays.asList("id", "name", "score");
    private static final List<String> HOLDERS = Arrays.asList("?", "?", "?");

    private static Configuration conf(String json) {
        return Configuration.from("{"
                + "\"column\":[\"id\",\"name\",\"score\"],"
                + "\"writeMode\":\"merge\""
                + (json == null || json.isEmpty() ? "" : "," + json)
                + "}");
    }

    // ---------- 配置校验 ----------

    @Test
    @DisplayName("校验：merge 必须配置 uniqueIndexColumn")
    public void mergeRequiresOnConflictColumn() {
        DataXException e = assertThrows(DataXException.class,
                () -> OracleWriterUtil.validateMergeConf(conf(null)));
        assertTrue(e.getMessage().contains("uniqueIndexColumn"), e.getMessage());
    }

    @Test
    @DisplayName("校验：uniqueIndexColumn 必须是 column 的子集")
    public void uniqueIndexColumnMustBeSubsetOfColumn() {
        DataXException e = assertThrows(DataXException.class,
                () -> OracleWriterUtil.validateMergeConf(conf("\"uniqueIndexColumn\":[\"not_exist\"]")));
        assertTrue(e.getMessage().contains("not_exist"), e.getMessage());
    }

    @Test
    @DisplayName("校验：uniqueIndexColumn 不允许重复列（忽略大小写）")
    public void uniqueIndexColumnRejectsDuplicates() {
        assertThrows(DataXException.class,
                () -> OracleWriterUtil.validateMergeConf(conf("\"uniqueIndexColumn\":[\"id\",\"ID\"]")));
    }

    @Test
    @DisplayName("校验：updateColumn 必须是 column 的子集且不允许重复")
    public void updateColumnValidated() {
        assertThrows(DataXException.class,
                () -> OracleWriterUtil.validateMergeConf(conf("\"uniqueIndexColumn\":[\"id\"],\"updateColumn\":[\"ghost\"]")));
        assertThrows(DataXException.class,
                () -> OracleWriterUtil.validateMergeConf(conf("\"uniqueIndexColumn\":[\"id\"],\"updateColumn\":[\"name\",\"NAME\"]")));
    }

    @Test
    @DisplayName("校验：column=* 时子集约束延迟到预处理展开后复核")
    public void wildcardColumnDefersSubsetCheck() {
        Configuration config = Configuration.from("{\"column\":[\"*\"],\"writeMode\":\"merge\",\"uniqueIndexColumn\":[\"id\"]}");
        OracleWriterUtil.validateMergeConf(config);
    }

    @Test
    @DisplayName("校验：大小写不敏感的子集匹配（Oracle 未加引号的标识符不区分大小写）")
    public void subsetCheckIsCaseInsensitive() {
        OracleWriterUtil.validateMergeConf(conf("\"uniqueIndexColumn\":[\"ID\"],\"updateColumn\":[\"NAME\"]"));
    }

    // ---------- 模板生成 ----------

    @Test
    @DisplayName("模板：缺省更新全部非匹配列，源列用 v1/v2 位置别名，占位符只出现一次")
    public void defaultUpdatesAllNonKeyColumns() {
        String sql = OracleWriterUtil.buildMergeTemplate(COLUMNS, HOLDERS,
                Collections.singletonList("id"), null);
        assertEquals("MERGE INTO %s t\n"
                + "USING (SELECT ? AS v1, ? AS v2, ? AS v3 FROM dual) s\n"
                + "ON (t.id = s.v1)\n"
                + "WHEN MATCHED THEN UPDATE SET t.name = s.v2, t.score = s.v3\n"
                + "WHEN NOT MATCHED THEN INSERT (id, name, score) VALUES (s.v1, s.v2, s.v3)", sql);
        assertEquals(3, count(sql, "?"), "每个占位符只应出现一次，绑定顺序与 column 一致");
    }

    @Test
    @DisplayName("模板：显式 updateColumn 只更新指定列")
    public void explicitUpdateColumns() {
        String sql = OracleWriterUtil.buildMergeTemplate(COLUMNS, HOLDERS,
                Collections.singletonList("id"), Collections.singletonList("score"));
        assertTrue(sql.contains("WHEN MATCHED THEN UPDATE SET t.score = s.v3\n"), sql);
        assertFalse(sql.contains("t.name = s.v2"), sql);
    }

    @Test
    @DisplayName("模板：updateColumn 中的匹配列被剔除，避免 ORA-38104")
    public void updateColumnExcludingOnColumns() {
        String sql = OracleWriterUtil.buildMergeTemplate(COLUMNS, HOLDERS,
                Collections.singletonList("id"), Arrays.asList("id", "name"));
        assertTrue(sql.contains("WHEN MATCHED THEN UPDATE SET t.name = s.v2\n"), sql);
        assertFalse(sql.contains("UPDATE SET t.id"), sql);
    }

    @Test
    @DisplayName("模板：没有可更新的列时省略 WHEN MATCHED，命中保持原值")
    public void noUpdatableColumnsOmitsWhenMatched() {
        String sql = OracleWriterUtil.buildMergeTemplate(
                Collections.singletonList("id"), Collections.singletonList("?"),
                Collections.singletonList("id"), null);
        assertFalse(sql.contains("WHEN MATCHED"), sql);
        assertTrue(sql.contains("WHEN NOT MATCHED THEN INSERT (id) VALUES (s.v1)"), sql);
    }

    @Test
    @DisplayName("模板：复合匹配列用 AND 连接，列名大小写不敏感映射到源别名")
    public void compositeOnClause() {
        String sql = OracleWriterUtil.buildMergeTemplate(COLUMNS, HOLDERS,
                Arrays.asList("ID", "name"), null);
        assertTrue(sql.contains("ON (t.ID = s.v1 AND t.name = s.v2)"), sql);
        assertTrue(sql.contains("WHEN MATCHED THEN UPDATE SET t.score = s.v3"), sql);
    }

    @Test
    @DisplayName("模板：缺少 uniqueIndexColumn 直接报错")
    public void templateRequiresOnConflictColumn() {
        assertThrows(DataXException.class,
                () -> OracleWriterUtil.buildMergeTemplate(COLUMNS, HOLDERS, null, null));
    }

    private static int count(String s, String needle) {
        int c = 0;
        for (int i = s.indexOf(needle); i >= 0; i = s.indexOf(needle, i + needle.length())) {
            c++;
        }
        return c;
    }
}