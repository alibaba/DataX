package com.alibaba.datax.plugin.writer.sqlserverwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.util.Configuration;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * SqlServerWriter Task 侧单元测试：不依赖数据库连接。
 * 通过真实的 SqlServerWriterTask 驱动 SQL 计算路由，覆盖 insert 旧路径（含缺省 writeMode）
 * 行为不变、upsert 的 MERGE INTO 语句生成。
 * 配置校验与模板生成的纯逻辑用例见 SqlServerWriterUpsertTest。
 */
public class SqlServerWriterTaskTest {

    /**
     * 桥接父类 protected 成员，便于在同包测试中驱动真实的 SQL 计算逻辑。
     */
    private static final class TestableTask extends SqlServerWriter.SqlServerWriterTask {
        TestableTask(Configuration sliceConfig) {
            super(sliceConfig);
        }

        void setMeta(Triple<List<String>, List<Integer>, List<String>> meta) {
            this.resultSetMetaData = meta;
        }

        void bind(PreparedStatement ps, int index, int type, Column column) throws SQLException {
            fillPreparedStatementColumnType(ps, index, type, null, column);
        }

        String buildSql() {
            calcWriteRecordSql();
            return this.writeRecordSql;
        }
    }

    private static Configuration sliceConfig(String extraJson) {
        String json = "{"
                + "\"username\":\"u\",\"password\":\"p\","
                + "\"jdbcUrl\":\"jdbc:sqlserver://127.0.0.1:1433;databaseName=test\","
                + "\"table\":\"t\","
                + "\"column\":[\"id\",\"name\",\"score\"],"
                + "\"batchSize\":10,"
                + "\"insertOrReplaceTemplate\":\"INSERT INTO %s (id,name,score) VALUES(?,?,?)\""
                + (extraJson == null || extraJson.isEmpty() ? "" : "," + extraJson)
                + "}";
        return Configuration.from(json);
    }

    private static TestableTask task(Configuration conf) {
        TestableTask task = new TestableTask(conf);
        task.init(conf);
        task.setMeta(Triple.of(
                Arrays.asList("id", "name", "score"),
                Arrays.asList(Types.BIGINT, Types.VARCHAR, Types.DECIMAL),
                Arrays.asList("bigint", "varchar", "decimal")));
        return task;
    }

    @Test
    public void bindsDecimalExponentsAsPlainText() throws Exception {
        TestableTask task = task(sliceConfig(null));
        PreparedStatement ps = mock(PreparedStatement.class);
        task.bind(ps, 0, Types.NUMERIC, new DoubleColumn("1.303677E7"));
        task.bind(ps, 1, Types.DECIMAL, new DoubleColumn("0E-8"));
        task.bind(ps, 2, Types.DECIMAL, new StringColumn("-1.23e-5"));

        verify(ps).setString(1, "13036770");
        verify(ps).setString(2, "0.00000000");
        verify(ps).setString(3, "-0.0000123");
    }

    @Test
    public void keepsTextAndEmptyValueHandling() throws Exception {
        TestableTask task = task(sliceConfig(null));
        PreparedStatement ps = mock(PreparedStatement.class);
        task.bind(ps, 0, Types.VARCHAR, new StringColumn("1E7"));
        task.bind(ps, 1, Types.DECIMAL, new StringColumn(""));
        task.bind(ps, 2, Types.NUMERIC, new StringColumn("error"));
        task.bind(ps, 3, Types.DECIMAL, new StringColumn("1E1000000"));
        task.bind(ps, 4, Types.DECIMAL, new DoubleColumn());

        verify(ps).setString(1, "1E7");
        verify(ps).setString(2, null);
        verify(ps).setString(3, "error");
        verify(ps).setString(4, "1E1000000");
        verify(ps).setString(5, null);
    }

    // ---------- insert 旧路径：行为保持不变 ----------

    @Test
    @DisplayName("insert 旧路径：缺省 writeMode 沿用预处理生成的 INSERT 模板")
    public void defaultInsertPathUnchanged() {
        TestableTask task = task(sliceConfig(null));
        assertEquals("INSERT INTO t (id,name,score) VALUES(?,?,?)", task.buildSql());
    }

    @Test
    @DisplayName("insert 旧路径：显式 writeMode=insert 与缺省行为一致")
    public void explicitInsertPathUnchanged() {
        TestableTask task = task(sliceConfig("\"writeMode\":\"insert\""));
        assertEquals("INSERT INTO t (id,name,score) VALUES(?,?,?)", task.buildSql());
    }

    // ---------- upsert：SQL 路由 ----------

    @Test
    @DisplayName("upsert：conflictMode=replace 生成完整 MERGE INTO")
    public void upsertBuildsMergeInto() {
        TestableTask task = task(sliceConfig(
                "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"replace\""));
        assertEquals("MERGE INTO t WITH (HOLDLOCK) t\n"
                + "USING (SELECT ? AS v1, ? AS v2, ? AS v3) s\n"
                + "ON (t.id = s.v1)\n"
                + "WHEN MATCHED THEN UPDATE SET t.name = s.v2, t.score = s.v3\n"
                + "WHEN NOT MATCHED THEN INSERT (id, name, score) VALUES (s.v1, s.v2, s.v3);", task.buildSql());
    }

    @Test
    @DisplayName("upsert：conflictMode=ignore 只保留 WHEN NOT MATCHED")
    public void upsertIgnoreOmitsWhenMatched() {
        TestableTask task = task(sliceConfig(
                "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"ignore\""));
        String sql = task.buildSql();
        assertFalse(sql.contains("WHEN MATCHED"), sql);
        assertTrue(sql.endsWith(";"), sql);
    }

    @Test
    @DisplayName("upsert：writeMode 大小写不敏感")
    public void upsertWriteModeIsCaseInsensitive() {
        TestableTask task = task(sliceConfig(
                "\"writeMode\":\"UPSERT\",\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"replace\""));
        assertTrue(task.buildSql().startsWith("MERGE INTO t WITH (HOLDLOCK) t"), task.buildSql());
    }

    @Test
    @DisplayName("upsert：二维 uniqueIndexColumns 多组唯一键 ON 用 OR 连接")
    public void upsertMultipleUniqueGroups() {
        TestableTask task = task(sliceConfig(
                "\"writeMode\":\"upsert\",\"uniqueIndexColumns\":[[\"id\"],[\"name\"]],\"conflictMode\":\"replace\""));
        String sql = task.buildSql();
        assertTrue(sql.contains("ON ((t.id = s.v1) OR (t.name = s.v2))"), sql);
        assertTrue(sql.contains("WHEN MATCHED THEN UPDATE SET t.score = s.v3"), sql);
    }
}