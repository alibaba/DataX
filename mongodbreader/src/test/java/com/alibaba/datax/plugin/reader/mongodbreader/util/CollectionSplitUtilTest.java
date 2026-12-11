package com.alibaba.datax.plugin.reader.mongodbreader.util;

import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * collStats 的 count 字段在不同集合上类型不同，这里锁定解析行为。
 *
 * <p>真实场景参考：
 * <ul>
 *   <li>普通小集合：int32（历史实现只支持这种）</li>
 *   <li>文档数超过 2^31-1 的集合：int64 或 double</li>
 *   <li>时间序列集合：collStats 不带 count</li>
 * </ul>
 */
public class CollectionSplitUtilTest {

    @Test
    @DisplayName("count 为 int32 时按原值返回")
    public void testReadDocCountFromInt32() {
        Document collStats = new Document("count", 1000);
        assertEquals(1000L, CollectionSplitUtil.readDocCount(collStats, 2));
    }

    @Test
    @DisplayName("count 为 int64 时不再溢出，超过 2^31-1 也能正确返回")
    public void testReadDocCountFromInt64() {
        long count = 2_500_000_000L;
        Document collStats = new Document("count", count);
        assertEquals(count, CollectionSplitUtil.readDocCount(collStats, 2));
    }

    @Test
    @DisplayName("count 为 double 时按 long 截断返回")
    public void testReadDocCountFromDouble() {
        Document collStats = new Document("count", 2.5e9d);
        assertEquals(2_500_000_000L, CollectionSplitUtil.readDocCount(collStats, 2));
    }

    @Test
    @DisplayName("时序集合没有 count 字段时退化为 0，由调用方降级为单 task")
    public void testReadDocCountAbsent() {
        Document collStats = new Document("ns", "datax_it.it_mongo_reader_types");
        assertEquals(0L, CollectionSplitUtil.readDocCount(collStats, 2));
    }
}