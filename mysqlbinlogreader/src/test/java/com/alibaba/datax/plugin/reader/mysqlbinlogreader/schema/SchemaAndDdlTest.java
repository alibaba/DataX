package com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema;

import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.ColumnMeta;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.DdlApplier;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.SchemaTracker;
import com.alibaba.datax.plugin.reader.mysqlbinlogreader.schema.TableFilter;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** DDL 事件序跟踪 + stale 兜底 + 正则缓存。 */
public class SchemaAndDdlTest {

    private SchemaTracker tracker;
    private TableFilter filter;
    private DdlApplier applier;

    @BeforeEach
    public void setUp() {
        tracker = new SchemaTracker((db, table) -> {
            if ("shop".equals(db) && "t1".equals(table)) {
                return Arrays.asList(
                        new ColumnMeta("id", "int", "int(11)", null, true),
                        new ColumnMeta("name", "varchar", "varchar(64)", "utf8mb4", false));
            }
            return null;
        });
        tracker.preload("shop", "t1");
        filter = new TableFilter(Arrays.asList(Pattern.compile("shop")), Arrays.asList(Pattern.compile("t1")));
        applier = new DdlApplier(tracker, filter);
    }

    private List<ColumnMeta> cols() {
        return tracker.get("shop", "t1").getColumns();
    }

    @Test
    public void laterDdlPreservesEarlierColumnLayouts() {
        SchemaTracker.TableSchema before = tracker.get("shop", "t1");
        applier.apply("shop", "ALTER TABLE t1 ADD COLUMN age INT");
        SchemaTracker.TableSchema afterAdd = tracker.get("shop", "t1");
        applier.apply("shop", "ALTER TABLE t1 DROP COLUMN name");

        assertEquals(1, afterAdd.indexOf("name"));
        assertEquals(2, afterAdd.indexOf("age"));
        assertEquals(-1, before.indexOf("age"));
        assertEquals(-1, tracker.get("shop", "t1").indexOf("name"));
    }

    @Test
    public void addColumnAppends() {
        applier.apply("shop", "ALTER TABLE t1 ADD COLUMN age INT");
        assertEquals(3, cols().size());
        assertEquals("age", cols().get(2).getName());
        assertEquals("int", cols().get(2).getDataType());
    }

    @Test
    public void addColumnFirstAndAfter() {
        applier.apply("shop", "ALTER TABLE t1 ADD COLUMN c0 INT FIRST");
        assertEquals("c0", cols().get(0).getName());
        applier.apply("shop", "ALTER TABLE t1 ADD COLUMN c1 INT AFTER id");
        assertEquals("c1", cols().get(2).getName());
    }

    @Test
    public void dropColumnRemoves() {
        applier.apply("shop", "ALTER TABLE t1 DROP COLUMN name");
        assertEquals(1, cols().size());
        assertEquals("id", cols().get(0).getName());
    }

    @Test
    public void changeColumnRenames() {
        applier.apply("shop", "ALTER TABLE t1 CHANGE COLUMN name full_name VARCHAR(128)");
        assertEquals("full_name", cols().get(1).getName());
        assertTrue(cols().get(1).getColumnType().contains("128"));
    }

    @Test
    public void modifyColumnKeepsNameChangesType() {
        applier.apply("shop", "ALTER TABLE t1 MODIFY COLUMN name TEXT");
        assertEquals("name", cols().get(1).getName());
        assertEquals("text", cols().get(1).getDataType());
    }

    @Test
    public void unsignedFlagParsed() {
        applier.apply("shop", "ALTER TABLE t1 ADD COLUMN big BIGINT UNSIGNED");
        assertTrue(cols().get(2).isUnsigned());
    }

    @Test
    public void renameTableMigrates() {
        applier.apply("shop", "RENAME TABLE t1 TO t2");
        assertNull(tracker.get("shop", "t1"));
        assertEquals(2, tracker.get("shop", "t2").columnCount());
    }

    @Test
    public void dropTableRemoves() {
        applier.apply("shop", "DROP TABLE t1");
        assertNull(tracker.get("shop", "t1"));
    }

    @Test
    public void unparseableDdlMarksStale() {
        applier.apply("shop", "ALTER TABLE t1 ADD COLUMN (((broken");
        assertTrue(tracker.get("shop", "t1").isStale());
    }

    @Test
    public void unsupportedAlterItemMarksStale() {
        applier.apply("shop", "ALTER TABLE t1 ADD INDEX idx_name (name)");
        assertTrue(tracker.get("shop", "t1").isStale());
    }

    @Test
    public void beginCommitIgnored() {
        applier.apply("shop", "BEGIN");
        applier.apply("shop", "COMMIT");
        assertFalse(tracker.get("shop", "t1").isStale());
        assertEquals(2, cols().size());
    }

    @Test
    public void qualifiedNameResolves() {
        applier.apply("other", "ALTER TABLE shop.t1 ADD COLUMN x INT");
        assertEquals(3, cols().size());
    }

    @Test
    public void backquotedNamesUnquoted() {
        applier.apply("shop", "ALTER TABLE `t1` ADD COLUMN `new col` INT");
        assertEquals("new col", cols().get(2).getName());
    }

    // ── stale 兜底 ────────────────────────────────────────────

    @Test
    public void staleRefetchMatchingCountRecovers() {
        tracker.markStale("shop", "t1");
        SchemaTracker.TableSchema schema = tracker.onTableMap(10, "shop", "t1", 2);
        assertFalse(schema.isStale());
        assertEquals(2, schema.columnCount());
    }

    @Test
    public void columnCountMismatchFails() {
        try {
            tracker.onTableMap(10, "shop", "t1", 5); // 库里 2 列，事件 5 列
            org.junit.jupiter.api.Assertions.fail("应当失败");
        } catch (com.alibaba.datax.common.exception.DataXException e) {
            assertTrue(e.getMessage().contains("不一致"));
        }
    }

    // ── 正则缓存 ──────────────────────────────────────────────

    @Test
    public void filterMatchesWholeString() {
        TableFilter f = new TableFilter(
                Arrays.asList(Pattern.compile("shop_\\d+")),
                Arrays.asList(Pattern.compile("order_\\d+")));
        assertTrue(f.matchTable("shop_1", "order_2"));
        assertFalse(f.matchTable("xshop_1", "order_2")); // 整串匹配非 find
        assertFalse(f.matchTable("shop_1", "order_2x"));
        assertFalse(f.matchTable("shop", "order_2"));
    }

    @Test
    public void filterCachesResult() {
        // 用计数 Pattern 不可行（final），改验证行为一致性 + 二次调用
        TableFilter f = new TableFilter(Arrays.asList(Pattern.compile("db")), Arrays.asList(Pattern.compile("t")));
        assertTrue(f.matchTable("db", "t"));
        assertTrue(f.matchTable("db", "t"));
        assertFalse(f.matchTable("db", "x"));
        assertFalse(f.matchTable("db", "x"));
    }
}