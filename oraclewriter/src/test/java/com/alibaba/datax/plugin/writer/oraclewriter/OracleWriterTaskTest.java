package com.alibaba.datax.plugin.writer.oraclewriter;

import com.alibaba.datax.common.util.Configuration;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * OracleWriter Task 侧单元测试：不依赖数据库连接。
 * 通过真实的 OracleWriterTask 驱动 SQL 计算路由，覆盖 insert 旧路径（含缺省 writeMode）
 * 行为不变、merge 的 MERGE INTO 语句生成。
 * 配置校验与模板生成的纯逻辑用例见 OracleWriterMergeTest。
 */
public class OracleWriterTaskTest {

    /**
     * 桥接父类 protected 成员，便于在同包测试中驱动真实的 SQL 计算逻辑。
     */
    private static final class TestableTask extends OracleWriter.OracleWriterTask {
        TestableTask(Configuration sliceConfig) {
            super(sliceConfig);
        }

        void setMeta(Triple<List<String>, List<Integer>, List<String>> meta) {
            this.resultSetMetaData = meta;
        }

        String buildSql() {
            calcWriteRecordSql();
            return this.writeRecordSql;
        }
    }

    private static Configuration sliceConfig(String extraJson) {
        String json = "{"
                + "\"username\":\"u\",\"password\":\"p\","
                + "\"jdbcUrl\":\"jdbc:oracle:thin:@127.0.0.1:1521/FREEPDB1\","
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
                Arrays.asList(Types.NUMERIC, Types.VARCHAR, Types.NUMERIC),
                Arrays.asList("NUMBER", "VARCHAR2", "NUMBER")));
        return task;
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

    // ---------- merge：SQL 路由 ----------

    @Test
    @DisplayName("merge：生成 MERGE INTO，缺省更新全部非匹配列")
    public void mergeBuildsMergeInto() {
        TestableTask task = task(sliceConfig(
                "\"writeMode\":\"merge\",\"uniqueIndexColumn\":[\"id\"]"));
        assertEquals("MERGE INTO t t\n"
                + "USING (SELECT ? AS v1, ? AS v2, ? AS v3 FROM dual) s\n"
                + "ON (t.id = s.v1)\n"
                + "WHEN MATCHED THEN UPDATE SET t.name = s.v2, t.score = s.v3\n"
                + "WHEN NOT MATCHED THEN INSERT (id, name, score) VALUES (s.v1, s.v2, s.v3)", task.buildSql());
    }

    @Test
    @DisplayName("merge：显式 updateColumn 只更新指定列")
    public void mergeWithExplicitUpdateColumns() {
        TestableTask task = task(sliceConfig(
                "\"writeMode\":\"merge\",\"uniqueIndexColumn\":[\"id\"],\"updateColumn\":[\"score\"]"));
        assertTrue(task.buildSql().contains("WHEN MATCHED THEN UPDATE SET t.score = s.v3\n"), task.buildSql());
    }

    @Test
    @DisplayName("merge：writeMode 大小写不敏感")
    public void mergeWriteModeIsCaseInsensitive() {
        TestableTask task = task(sliceConfig(
                "\"writeMode\":\"MERGE\",\"uniqueIndexColumn\":[\"id\"]"));
        assertTrue(task.buildSql().startsWith("MERGE INTO t t"), task.buildSql());
    }
}