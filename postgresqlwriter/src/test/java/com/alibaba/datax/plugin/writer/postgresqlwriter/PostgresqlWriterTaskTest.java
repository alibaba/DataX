package com.alibaba.datax.plugin.writer.postgresqlwriter;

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
 * PostgresqlWriter Task 侧单元测试：不依赖数据库连接。
 * 通过真实的 PgWriterTask 驱动 SQL 计算路由，覆盖 insert 旧路径（含缺省 writeMode）
 * 行为不变、upsert 的 ON CONFLICT 语句生成与 ?::type 占位符。
 * 配置校验与模板生成的纯逻辑用例见 PostgresqlWriterUpsertTest。
 */
public class PostgresqlWriterTaskTest {

    /**
     * 桥接父类 protected 成员，便于在同包测试中驱动真实的 SQL 计算逻辑。
     */
    private static final class TestableTask extends PostgresqlWriter.PgWriterTask {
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
                + "\"jdbcUrl\":\"jdbc:postgresql://127.0.0.1:5432/test\","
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
                Arrays.asList(Types.INTEGER, Types.VARCHAR, Types.NUMERIC),
                Arrays.asList("int4", "varchar", "numeric")));
        return task;
    }

    private static TestableTask enumTask(String extraJson) {
        String json = "{"
                + "\"username\":\"u\",\"password\":\"p\","
                + "\"jdbcUrl\":\"jdbc:postgresql://127.0.0.1:5432/test\","
                + "\"table\":\"t\","
                + "\"column\":[\"id\",\"status\"],"
                + "\"batchSize\":10,"
                + "\"insertOrReplaceTemplate\":\"INSERT INTO %s (id,status) VALUES(?,?)\""
                + (extraJson == null || extraJson.isEmpty() ? "" : "," + extraJson)
                + "}";
        Configuration conf = Configuration.from(json);
        TestableTask task = new TestableTask(conf);
        task.init(conf);
        task.setMeta(Triple.of(
                Arrays.asList("id", "status"),
                Arrays.asList(Types.INTEGER, Types.VARCHAR),
                Arrays.asList("int4", "UserStatus")));
        return task;
    }

    private static TestableTask smallserialTask() {
        String json = "{"
                + "\"username\":\"u\",\"password\":\"p\","
                + "\"jdbcUrl\":\"jdbc:postgresql://127.0.0.1:5432/test\","
                + "\"table\":\"t\","
                + "\"column\":[\"id\",\"small_id\"],"
                + "\"batchSize\":10,"
                + "\"insertOrReplaceTemplate\":\"INSERT INTO %s (id,small_id) VALUES(?,?)\""
                + "}";
        Configuration conf = Configuration.from(json);
        TestableTask task = new TestableTask(conf);
        task.init(conf);
        task.setMeta(Triple.of(
                Arrays.asList("id", "small_id"),
                Arrays.asList(Types.INTEGER, Types.SMALLINT),
                Arrays.asList("int4", "smallserial")));
        return task;
    }

    // ---------- insert 旧路径：行为保持不变 ----------

    @Test
    @DisplayName("insert 旧路径：缺省 writeMode 生成原有 INSERT 语句，占位符为 ?::type")
    public void defaultInsertPathUnchanged() {
        TestableTask task = task(sliceConfig(null));
        assertEquals("INSERT INTO t (id,name,score) VALUES(?::int4,?::varchar,?::numeric)",
                task.buildSql());
    }

    @Test
    @DisplayName("insert 旧路径：显式 writeMode=insert 与缺省行为一致")
    public void explicitInsertPathUnchanged() {
        TestableTask task = task(sliceConfig("\"writeMode\":\"insert\""));
        assertEquals("insert INTO t (id,name,score) VALUES(?::int4,?::varchar,?::numeric)",
                task.buildSql());
    }

    @Test
    @DisplayName("insert：混合大小写枚举类型名加引号（issue #1733）")
    public void insertQuotesMixedCaseEnumType() {
        TestableTask task = enumTask(null);
        assertEquals("INSERT INTO t (id,status) VALUES(?::int4,?::\"UserStatus\")",
                task.buildSql());
    }

    @Test
    @DisplayName("insert：pgjdbc 返回的 smallserial 伪类型名映射为 int2")
    public void insertMapsSmallserialToInt2() {
        TestableTask task = smallserialTask();
        assertEquals("INSERT INTO t (id,small_id) VALUES(?::int4,?::int2)",
                task.buildSql());
    }

    // ---------- upsert：SQL 路由与 ?::type 占位符 ----------

    @Test
    @DisplayName("upsert+update：缺省更新全部非冲突列，占位符按列类型 ?::type 强转")
    public void upsertBuildsOnConflictDoUpdate() {
        TestableTask task = task(sliceConfig(
                "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"]"));
        assertEquals("INSERT INTO t (id,name,score) VALUES(?::int4,?::varchar,?::numeric)"
                        + " ON CONFLICT (id) DO UPDATE SET name=excluded.name,score=excluded.score",
                task.buildSql());
    }

    @Test
    @DisplayName("upsert+update：显式 updateColumns 只更新指定列")
    public void upsertWithExplicitUpdateColumns() {
        TestableTask task = task(sliceConfig(
                "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"],\"updateColumns\":[\"score\"]"));
        assertEquals("INSERT INTO t (id,name,score) VALUES(?::int4,?::varchar,?::numeric)"
                        + " ON CONFLICT (id) DO UPDATE SET score=excluded.score",
                task.buildSql());
    }

    @Test
    @DisplayName("upsert+do nothing：conflictMode=ignore 生成 DO NOTHING")
    public void upsertBuildsOnConflictDoNothing() {
        TestableTask task = task(sliceConfig(
                "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"ignore\""));
        assertEquals("INSERT INTO t (id,name,score) VALUES(?::int4,?::varchar,?::numeric)"
                        + " ON CONFLICT (id) DO NOTHING",
                task.buildSql());
    }

    @Test
    @DisplayName("upsert：writeMode 大小写不敏感")
    public void upsertWriteModeIsCaseInsensitive() {
        TestableTask task = task(sliceConfig(
                "\"writeMode\":\"UPSERT\",\"uniqueIndexColumn\":[\"id\"]"));
        assertTrue(task.buildSql().endsWith("ON CONFLICT (id) DO UPDATE SET name=excluded.name,score=excluded.score"));
    }

    @Test
    @DisplayName("upsert：混合大小写枚举类型名加引号（issue #1733）")
    public void upsertQuotesMixedCaseEnumType() {
        TestableTask task = enumTask("\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"]");
        assertEquals("INSERT INTO t (id,status) VALUES(?::int4,?::\"UserStatus\")"
                        + " ON CONFLICT (id) DO UPDATE SET status=excluded.status",
                task.buildSql());
    }

    // ---------- char/character/bpchar 列：占位符走 varchar，避免 ?::char 截断（#1928） ----------

    /**
     * char 列场景：c2 为 char(2)（官方驱动报 bpchar），c1 为内部 "char"（驱动报 char），
     * ce 为另一驱动可能报的 character，v2 为 varchar(2)。元数据类型名不带长度。
     */
    private static TestableTask charTask(Configuration conf) {
        TestableTask task = new TestableTask(conf);
        task.init(conf);
        task.setMeta(Triple.of(
                Arrays.asList("id", "c2", "c1", "ce", "v2"),
                Arrays.asList(Types.INTEGER, Types.CHAR, Types.CHAR, Types.CHAR, Types.VARCHAR),
                Arrays.asList("int4", "bpchar", "char", "character", "varchar")));
        return task;
    }

    private static Configuration charSliceConfig(String extraJson) {
        String json = "{"
                + "\"username\":\"u\",\"password\":\"p\","
                + "\"jdbcUrl\":\"jdbc:postgresql://127.0.0.1:5432/test\","
                + "\"table\":\"t\","
                + "\"column\":[\"id\",\"c2\",\"c1\",\"ce\",\"v2\"],"
                + "\"batchSize\":10,"
                + "\"insertOrReplaceTemplate\":\"INSERT INTO %s (id,c2,c1,ce,v2) VALUES(?,?,?,?,?)\""
                + (extraJson == null || extraJson.isEmpty() ? "" : "," + extraJson)
                + "}";
        return Configuration.from(json);
    }

    @Test
    @DisplayName("insert 路径：char/character/bpchar 列占位符为 ?::varchar，不生成 ?::char")
    public void insertCharColumnsCastToVarchar() {
        TestableTask task = charTask(charSliceConfig(null));
        assertEquals("INSERT INTO t (id,c2,c1,ce,v2) VALUES(?::int4,?::varchar,?::varchar,?::varchar,?::varchar)",
                task.buildSql());
    }

    @Test
    @DisplayName("upsert 路径：char/character/bpchar 列占位符同样为 ?::varchar")
    public void upsertCharColumnsCastToVarchar() {
        TestableTask task = charTask(charSliceConfig(
                "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"]"));
        assertEquals("INSERT INTO t (id,c2,c1,ce,v2) VALUES(?::int4,?::varchar,?::varchar,?::varchar,?::varchar)"
                        + " ON CONFLICT (id) DO UPDATE SET c2=excluded.c2,c1=excluded.c1,ce=excluded.ce,v2=excluded.v2",
                task.buildSql());
    }
}