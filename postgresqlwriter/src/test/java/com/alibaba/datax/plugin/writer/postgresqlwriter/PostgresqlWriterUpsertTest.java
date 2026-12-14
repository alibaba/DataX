package com.alibaba.datax.plugin.writer.postgresqlwriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.util.WriterUtil;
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
 * PostgresqlWriter upsert 能力的纯单元测试（不依赖数据库）：
 * insert 旧路径模板、upsert DO UPDATE / DO NOTHING 模板、?::type 占位符、
 * 配置校验与 PostgreSQL 版本判定。
 */
public class PostgresqlWriterUpsertTest {

    private static final List<String> COLUMNS = Arrays.asList("id", "name", "age");
    private static final List<String> HOLDERS = Arrays.asList("?::int4", "?::varchar", "?::int4");

    // ---------- insert 旧路径 ----------

    @Test
    @DisplayName("insert 旧路径：公共模板生成逻辑保持不变")
    public void insertTemplateUnchanged() {
        // 未配置 writeMode 时 Task 缺省为 INSERT，占位符为 ?::type（PostgreSQL 原有行为）
        String template = WriterUtil.getWriteTemplate(COLUMNS, HOLDERS, "INSERT",
                DataBaseType.PostgreSQL, false);
        assertEquals("INSERT INTO %s (id,name,age) VALUES(?::int4,?::varchar,?::int4)", template);

        // 其它数据库的普通 ? 占位符路径同样不受影响
        String plain = WriterUtil.getWriteTemplate(COLUMNS, Arrays.asList("?", "?", "?"), "INSERT",
                DataBaseType.MySql, false);
        assertEquals("INSERT INTO %s (id,name,age) VALUES(?,?,?)", plain);
    }

    @Test
    @DisplayName("writeMode 为 replace/update 等非法值时仍然报错")
    public void illegalWriteModeRejected() {
        for (String mode : new String[]{"replace", "update", "copy", "whatever"}) {
            PostgresqlWriter.Job job = new PostgresqlWriter.Job();
            job.setPluginJobConf(baseConfig("\"writeMode\":\"" + mode + "\","));
            DataXException e = assertThrows(DataXException.class, job::init);
            assertTrue(e.getMessage().contains("writeMode"), "报错信息应指出 writeMode 配置有误: " + e.getMessage());
        }
    }

    // ---------- ?::type 占位符 ----------

    @Test
    @DisplayName("列类型占位符：serial/bigserial/bit 特殊处理，char 族走 varchar，其余 ?::type 强转")
    public void valueHolderCasts() {
        assertEquals("?::int", PostgresqlWriterUtil.valueHolder("serial"));
        assertEquals("?::int8", PostgresqlWriterUtil.valueHolder("bigserial"));
        assertEquals("?::int2", PostgresqlWriterUtil.valueHolder("smallserial"));
        assertEquals("?::bit varying", PostgresqlWriterUtil.valueHolder("bit"));
        assertEquals("ST_GeomFromEWKT(?)", PostgresqlWriterUtil.valueHolder("geography"));
        assertEquals("?::int4", PostgresqlWriterUtil.valueHolder("int4"));
        assertEquals("?::varchar", PostgresqlWriterUtil.valueHolder("varchar"));
        assertEquals("?::timestamp", PostgresqlWriterUtil.valueHolder("timestamp"));
        assertEquals("?::bool", PostgresqlWriterUtil.valueHolder("bool"));
        assertEquals("?::numeric", PostgresqlWriterUtil.valueHolder("numeric"));
        // char 族类型名不带长度：?::char/?::character 等价于 character(1) 会截断数据（#1928），统一走 varchar
        assertEquals("?::varchar", PostgresqlWriterUtil.valueHolder("char"));
        assertEquals("?::varchar", PostgresqlWriterUtil.valueHolder("character"));
        assertEquals("?::varchar", PostgresqlWriterUtil.valueHolder("bpchar"));
        // 大小写不敏感
        assertEquals("?::int", PostgresqlWriterUtil.valueHolder("SERIAL"));
        assertEquals("?::int2", PostgresqlWriterUtil.valueHolder("SMALLSERIAL"));
        assertEquals("?::bit varying", PostgresqlWriterUtil.valueHolder("BIT"));
        assertEquals("?::varchar", PostgresqlWriterUtil.valueHolder("CHAR"));
        assertEquals("?::varchar", PostgresqlWriterUtil.valueHolder("CHARACTER"));
        assertEquals("?::varchar", PostgresqlWriterUtil.valueHolder("BPCHAR"));
    }

    @Test
    @DisplayName("类型名引用：混合大小写枚举类型加引号，已带引号的限定名不重复加引号")
    public void valueHolderQuotesTypeNames() {
        // issue #1733：未加引号的混合大小写 typname 会被 PostgreSQL 折叠成小写
        assertEquals("?::\"UserStatus\"", PostgresqlWriterUtil.valueHolder("UserStatus"));
        // pgjdbc 对非 public schema 限定类型已经返回带引号的形式，保持原样
        assertEquals("?::\"app\".\"UserStatus\"",
                PostgresqlWriterUtil.valueHolder("\"app\".\"UserStatus\""));
        // 未加引号的限定名逐段处理，全小写 schema 保持原样
        assertEquals("?::app.\"UserStatus\"", PostgresqlWriterUtil.valueHolder("app.UserStatus"));
        // 全小写类型名及标识符内转义引号
        assertEquals("?::userstatus", PostgresqlWriterUtil.valueHolder("userstatus"));
        assertEquals("?::\"Weird\"\"Name\"", PostgresqlWriterUtil.valueHolder("Weird\"Name"));
    }

    // ---------- upsert + DO UPDATE ----------

    @Test
    @DisplayName("upsert 缺省更新全部非冲突列，占位符带 ?::type 强转")
    public void upsertTemplateDefaultUpdateColumns() {
        String template = PostgresqlWriterUtil.buildUpsertTemplate(
                COLUMNS, HOLDERS, Collections.singletonList("id"), null, null);
        assertEquals("INSERT INTO %s (id,name,age) VALUES(?::int4,?::varchar,?::int4)"
                + " ON CONFLICT (id) DO UPDATE SET name=excluded.name,age=excluded.age", template);
    }

    @Test
    @DisplayName("upsert 显式 updateColumns 时只更新指定列")
    public void upsertTemplateExplicitUpdateColumns() {
        String template = PostgresqlWriterUtil.buildUpsertTemplate(
                COLUMNS, HOLDERS, Collections.singletonList("id"),
                Collections.singletonList("name"), "replace");
        assertEquals("INSERT INTO %s (id,name,age) VALUES(?::int4,?::varchar,?::int4)"
                + " ON CONFLICT (id) DO UPDATE SET name=excluded.name", template);
    }

    @Test
    @DisplayName("upsert 复合冲突键：缺省更新列排除全部冲突列")
    public void upsertTemplateCompositeConflictKey() {
        List<String> columns = Arrays.asList("a", "b", "c");
        List<String> holders = Arrays.asList("?::int4", "?::int4", "?::varchar");
        String template = PostgresqlWriterUtil.buildUpsertTemplate(
                columns, holders, Arrays.asList("a", "b"), null, null);
        assertEquals("INSERT INTO %s (a,b,c) VALUES(?::int4,?::int4,?::varchar)"
                + " ON CONFLICT (a,b) DO UPDATE SET c=excluded.c", template);
    }

    @Test
    @DisplayName("冲突列比较大小写不敏感（PostgreSQL 未加引号的标识符统一折叠为小写）")
    public void upsertTemplateConflictCompareIgnoreCase() {
        String template = PostgresqlWriterUtil.buildUpsertTemplate(
                Arrays.asList("ID", "name"), Arrays.asList("?::int4", "?::varchar"),
                Collections.singletonList("id"), null, null);
        assertEquals("INSERT INTO %s (ID,name) VALUES(?::int4,?::varchar)"
                + " ON CONFLICT (id) DO UPDATE SET name=excluded.name", template);
    }

    @Test
    @DisplayName("写入列全部为冲突列时无可更新列，退化为 DO NOTHING 而不是非法的空 SET")
    public void upsertTemplateAllColumnsConflict() {
        String template = PostgresqlWriterUtil.buildUpsertTemplate(
                Collections.singletonList("id"), Collections.singletonList("?::int4"),
                Collections.singletonList("id"), null, null);
        assertEquals("INSERT INTO %s (id) VALUES(?::int4) ON CONFLICT (id) DO NOTHING", template);
    }

    @Test
    @DisplayName("updateColumns 配置为空数组时等价于缺省：更新全部非冲突列")
    public void upsertTemplateEmptyUpdateColumnsMeansDefault() {
        String template = PostgresqlWriterUtil.buildUpsertTemplate(
                COLUMNS, HOLDERS, Collections.singletonList("id"),
                Collections.<String>emptyList(), null);
        assertEquals("INSERT INTO %s (id,name,age) VALUES(?::int4,?::varchar,?::int4)"
                + " ON CONFLICT (id) DO UPDATE SET name=excluded.name,age=excluded.age", template);
    }

    // ---------- upsert + DO NOTHING ----------

    @Test
    @DisplayName("conflictMode=ignore 生成 ON CONFLICT ... DO NOTHING")
    public void upsertTemplateDoNothing() {
        String template = PostgresqlWriterUtil.buildUpsertTemplate(
                COLUMNS, HOLDERS, Collections.singletonList("id"), null, "ignore");
        assertEquals("INSERT INTO %s (id,name,age) VALUES(?::int4,?::varchar,?::int4)"
                + " ON CONFLICT (id) DO NOTHING", template);

        // ignore 大小写不敏感，且忽略 updateColumns
        String upper = PostgresqlWriterUtil.buildUpsertTemplate(
                COLUMNS, HOLDERS, Collections.singletonList("id"),
                Collections.singletonList("name"), "IGNORE");
        assertEquals(template, upper);
    }

    @Test
    @DisplayName("非法 conflictMode / 缺失冲突列 / 占位符数量不匹配时报错")
    public void upsertTemplateIllegalArgs() {
        assertThrows(DataXException.class, () -> PostgresqlWriterUtil.buildUpsertTemplate(
                COLUMNS, HOLDERS, Collections.singletonList("id"), null, "reject"));
        assertThrows(DataXException.class, () -> PostgresqlWriterUtil.buildUpsertTemplate(
                COLUMNS, HOLDERS, null, null, null));
        assertThrows(DataXException.class, () -> PostgresqlWriterUtil.buildUpsertTemplate(
                COLUMNS, HOLDERS, Collections.<String>emptyList(), null, null));
        assertThrows(DataXException.class, () -> PostgresqlWriterUtil.buildUpsertTemplate(
                COLUMNS, Arrays.asList("?::int4"), Collections.singletonList("id"), null, null));
    }

    // ---------- 配置校验 ----------

    @Test
    @DisplayName("writeMode=upsert 必须配置 uniqueIndexColumn")
    public void upsertRequiresUniqueIndexColumn() {
        PostgresqlWriter.Job job = new PostgresqlWriter.Job();
        job.setPluginJobConf(baseConfig("\"writeMode\":\"upsert\","));
        DataXException e = assertThrows(DataXException.class, job::init);
        assertTrue(e.getMessage().contains("uniqueIndexColumn"), e.getMessage());
    }

    @Test
    @DisplayName("uniqueIndexColumn/updateColumns 必须是 column 的子集")
    public void upsertColumnsMustBeSubsetOfColumn() {
        PostgresqlWriter.Job notInColumn = new PostgresqlWriter.Job();
        notInColumn.setPluginJobConf(baseConfig(
                "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"not_exist\"],"));
        assertThrows(DataXException.class, notInColumn::init);

        PostgresqlWriter.Job badUpdate = new PostgresqlWriter.Job();
        badUpdate.setPluginJobConf(baseConfig(
                "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"],\"updateColumns\":[\"not_exist\"],"));
        assertThrows(DataXException.class, badUpdate::init);

        PostgresqlWriter.Job duplicate = new PostgresqlWriter.Job();
        duplicate.setPluginJobConf(baseConfig(
                "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\",\"ID\"],"));
        assertThrows(DataXException.class, duplicate::init);

        PostgresqlWriter.Job duplicateUpdate = new PostgresqlWriter.Job();
        duplicateUpdate.setPluginJobConf(baseConfig(
                "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"],\"updateColumns\":[\"name\",\"NAME\"],"));
        assertThrows(DataXException.class, duplicateUpdate::init);
    }

    @Test
    @DisplayName("column 为 * 时先跳过子集校验，预处理展开后复核仍拦截非法列")
    public void wildcardColumnDefersSubsetCheck() {
        // 预处理前 column=["*"] 尚未展开为真实列，不应误报子集错误
        PostgresqlWriterUtil.validateUpsertConf(Configuration.from(
                "{\"column\":[\"*\"],\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"]}"));
        // 预处理展开后复核：不在真实列中的冲突列仍然报错
        assertThrows(DataXException.class, () -> PostgresqlWriterUtil.validateUpsertConf(
                Configuration.from("{\"column\":[\"id\",\"name\"],\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"age\"]}")));
    }

    @Test
    @DisplayName("非法 conflictMode 在 Job 初始化阶段报错")
    public void upsertIllegalConflictModeRejected() {
        PostgresqlWriter.Job job = new PostgresqlWriter.Job();
        job.setPluginJobConf(baseConfig(
                "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"],\"conflictMode\":\"reject\","));
        DataXException e = assertThrows(DataXException.class, job::init);
        assertTrue(e.getMessage().contains("conflictMode"), e.getMessage());
    }

    @Test
    @DisplayName("合法的 upsert 配置通过校验（不触发数据库连接）")
    public void validUpsertConfPassesValidation() {
        Configuration config = baseConfig(
                "\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"],\"updateColumns\":[\"name\"],\"conflictMode\":\"replace\",");
        PostgresqlWriterUtil.validateUpsertConf(config);

        Configuration minimal = baseConfig("\"writeMode\":\"upsert\",\"uniqueIndexColumn\":[\"id\"],");
        PostgresqlWriterUtil.validateUpsertConf(minimal);
    }

    // ---------- 版本判定 ----------

    @Test
    @DisplayName("PostgreSQL 9.5 及以上支持 upsert，低版本明确拒绝")
    public void versionSupport() {
        assertFalse(PostgresqlWriterUtil.supportUpsert("8.4.22"));
        assertFalse(PostgresqlWriterUtil.supportUpsert("9.0.23"));
        assertFalse(PostgresqlWriterUtil.supportUpsert("9.4.26"));
        assertFalse(PostgresqlWriterUtil.supportUpsert("9.4"));

        assertTrue(PostgresqlWriterUtil.supportUpsert("9.5"));
        assertTrue(PostgresqlWriterUtil.supportUpsert("9.5.1"));
        assertTrue(PostgresqlWriterUtil.supportUpsert("9.6.24"));
        assertTrue(PostgresqlWriterUtil.supportUpsert("10.1"));
        assertTrue(PostgresqlWriterUtil.supportUpsert("14.5"));
        assertTrue(PostgresqlWriterUtil.supportUpsert("16.2 (Debian 16.2-1.pgdg120+2)"));
    }

    @Test
    @DisplayName("无法识别的版本号按支持处理，交由服务端校验语法")
    public void versionUnparseableAssumedSupported() {
        assertTrue(PostgresqlWriterUtil.supportUpsert(null));
        assertTrue(PostgresqlWriterUtil.supportUpsert(""));
        assertTrue(PostgresqlWriterUtil.supportUpsert("  "));
        assertTrue(PostgresqlWriterUtil.supportUpsert("unknown"));
        assertTrue(PostgresqlWriterUtil.supportUpsert("PostgreSQL-like 1.0"));
    }

    /**
     * 构造最小 writer 配置。extra 为追加的键值对片段（以逗号结尾），
     * 校验类用例在触发数据库连接之前就会报错，因此无需真实 jdbcUrl 可达。
     */
    private static Configuration baseConfig(String extra) {
        String json = "{"
                + "\"username\":\"u\","
                + "\"password\":\"p\","
                + extra
                + "\"column\":[\"id\",\"name\",\"age\"],"
                + "\"connection\":[{"
                + "\"jdbcUrl\":\"jdbc:postgresql://127.0.0.1:5432/no_such_db\","
                + "\"table\":[\"t\"]"
                + "}]"
                + "}";
        return Configuration.from(json);
    }
}
