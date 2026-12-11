package com.alibaba.datax.plugin.unstructuredstorage.writer;

import com.alibaba.datax.common.element.BytesColumn;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import org.apache.commons.codec.binary.Base64;
import org.apache.commons.codec.binary.Hex;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.BufferedWriter;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * jsonl 写出单元测试（基于 PR #2315 重写）。
 *
 * <p>覆盖：key 保序、null 三态（JSON null / 空串 / 字面串）、writeNullKey、
 * 类型化输出（number/boolean 不带引号、BigInteger 超 long 范围无损、BigDecimal 保 scale）、
 * 列级/插件级 dateFormat、BYTES base64/hex、escapeNoneAscii、lineDelimiter、
 * 空 record 写 {}、header 校验（缺失/重复/空白）、column 对齐校验、
 * 列数不匹配走脏数据链路、csv/text 既有行为回归。</p>
 */
@DisplayName("jsonl 写出单元测试")
public class UnstructuredStorageWriterUtilJsonlTest {

    /** 走 produce + transport 链路，返回写出的内容。 */
    private static String writeRecords(String jsonConfig, List<Record> records,
                                       com.alibaba.datax.common.plugin.TaskPluginCollector collector) {
        Configuration conf = Configuration.from(jsonConfig);
        UnstructuredStorageWriterUtil.validateParameter(conf);
        StringWriter sw = new StringWriter();
        UnstructuredWriter writer = UnstructuredStorageWriterUtil.produceUnstructuredWriter(
                conf.getString(Key.FILE_FORMAT), conf, sw);
        UnstructuredStorageWriterUtil.JsonlTransportContext context =
                UnstructuredStorageWriterUtil.buildJsonlTransportContext(conf);
        for (Record record : records) {
            UnstructuredStorageWriterUtil.transportOneRecordJsonl(record, context, collector, writer);
        }
        return sw.toString();
    }

    private static String baseConfig(String extra) {
        return "{\"writeMode\":\"append\",\"fileFormat\":\"jsonl\",\"header\":[\"id\",\"name\",\"score\",\"enabled\",\"ts\"]"
                + (extra.isEmpty() ? "" : "," + extra) + "}";
    }

    private static List<String> lines(String content) {
        List<String> result = new ArrayList<String>();
        for (String line : content.split("\n", -1)) {
            if (!line.isEmpty()) {
                result.add(line);
            }
        }
        return result;
    }

    // ---------------------------------------------------------------- key 保序与类型化

    @Test
    @DisplayName("key 按 header 顺序保序；number/boolean 输出原生 JSON 类型不带引号")
    void keyOrderAndNativeTypes() {
        Record record = TestRecords.row(1L, "张三", 95.5d, true, "2024-01-15");
        String content = writeRecords(baseConfig(""), Arrays.asList(record), TestCollectors.noDirty());
        List<String> lines = lines(content);
        assertEquals(1, lines.size());
        JSONObject obj = JSON.parseObject(lines.get(0));
        assertEquals(Arrays.asList("id", "name", "score", "enabled", "ts"), new ArrayList<String>(obj.keySet()));
        assertEquals(1L, obj.getLongValue("id"));
        assertEquals("张三", obj.getString("name"));
        assertEquals(95.5d, obj.getDoubleValue("score"), 0.0001);
        assertTrue(obj.getBooleanValue("enabled"));
        // 原生类型：原文里 number/boolean 不带引号
        assertTrue(lines.get(0).contains("\"id\":1"), lines.get(0));
        assertTrue(lines.get(0).contains("\"enabled\":true"), lines.get(0));
        assertFalse(lines.get(0).contains("\"id\":\"1\""), lines.get(0));
    }

    @Test
    @DisplayName("LONG 超 long 范围用 BigInteger 无损输出；DOUBLE 保 scale")
    void bigIntegerAndBigDecimalScale() {
        Record record = TestRecords.record();
        record.addColumn(new LongColumn(new BigInteger("9007199254740993")));
        record.addColumn(new StringColumn("x"));
        record.addColumn(new DoubleColumn(new BigDecimal("1.10")));
        record.addColumn(new StringColumn("y"));
        record.addColumn(new StringColumn("z"));
        String content = writeRecords(baseConfig(""), Arrays.asList(record), TestCollectors.noDirty());
        String line = lines(content).get(0);
        assertTrue(line.contains("\"id\":9007199254740993"), line);
        assertTrue(line.contains("\"score\":1.10"), line);
    }

    // ---------------------------------------------------------------- null 三态

    @Test
    @DisplayName("null 默认写 JSON null（key 保留）")
    void nullAsJsonNullByDefault() {
        Record record = TestRecords.row(1L, null, 1.0d, true, "2024-01-15");
        String content = writeRecords(baseConfig(""), Arrays.asList(record), TestCollectors.noDirty());
        JSONObject obj = JSON.parseObject(lines(content).get(0));
        assertTrue(obj.containsKey("name"));
        assertNull(obj.get("name"));
        assertTrue(lines(content).get(0).contains("\"name\":null"));
    }

    @Test
    @DisplayName("nullFormat 空串：null 列写成空字符串")
    void nullFormatEmptyString() {
        Record record = TestRecords.row(1L, null, 1.0d, true, "2024-01-15");
        String content = writeRecords(baseConfig("\"nullFormat\":\"\""), Arrays.asList(record), TestCollectors.noDirty());
        JSONObject obj = JSON.parseObject(lines(content).get(0));
        assertEquals("", obj.getString("name"));
    }

    @Test
    @DisplayName("nullFormat 字面串：null 列写成该字符串")
    void nullFormatLiteral() {
        Record record = TestRecords.row(1L, null, 1.0d, true, "2024-01-15");
        String content = writeRecords(baseConfig("\"nullFormat\":\"\\\\N\""), Arrays.asList(record), TestCollectors.noDirty());
        JSONObject obj = JSON.parseObject(lines(content).get(0));
        assertEquals("\\N", obj.getString("name"));
    }

    @Test
    @DisplayName("writeNullKey=false：null 列的 key 不写（稀疏模式）")
    void writeNullKeyFalse() {
        Record record = TestRecords.row(1L, null, 1.0d, true, "2024-01-15");
        String content = writeRecords(baseConfig("\"writeNullKey\":false"), Arrays.asList(record), TestCollectors.noDirty());
        JSONObject obj = JSON.parseObject(lines(content).get(0));
        assertFalse(obj.containsKey("name"));
        assertTrue(obj.containsKey("id"));
    }

    // ---------------------------------------------------------------- 日期

    @Test
    @DisplayName("列级 dateFormat 优先于插件级；插件级优先于 DataX 默认")
    void columnDateFormatPriority() {
        // 用固定 epoch millis 造 DateColumn，避免 java.sql.Date.valueOf 依赖 JVM 默认时区（CI 为 UTC）。
        // 1705276800000L = 2024-01-15T00:00:00Z = 2024-01-15 08:00:00 GMT+8（DataX 默认时区）。
        Record record = TestRecords.row(1L, "a", 1.0d, true, new java.util.Date(1705276800000L));
        // 列级覆盖第 5 列（DATETIME 子类型，GMT+8 渲染为 08:00:00）
        String extra = "\"dateFormat\":\"yyyy/MM/dd\",\"column\":[{},{},{},{},{\"dateFormat\":\"yyyy-MM-dd'T'HH:mm:ss\"}]";
        String content = writeRecords(baseConfig(extra), Arrays.asList(record), TestCollectors.noDirty());
        JSONObject obj = JSON.parseObject(lines(content).get(0));
        assertEquals("2024-01-15T08:00:00", obj.getString("ts"));

        // 只有插件级
        content = writeRecords(baseConfig("\"dateFormat\":\"yyyy/MM/dd\""), Arrays.asList(record), TestCollectors.noDirty());
        obj = JSON.parseObject(lines(content).get(0));
        assertEquals("2024/01/15", obj.getString("ts"));

        // 都无：DataX 默认（DATETIME 子类型 → yyyy-MM-dd HH:mm:ss，GMT+8）
        content = writeRecords(baseConfig(""), Arrays.asList(record), TestCollectors.noDirty());
        obj = JSON.parseObject(lines(content).get(0));
        assertEquals("2024-01-15 08:00:00", obj.getString("ts"));
    }

    @Test
    @DisplayName("DATETIME 默认格式 yyyy-MM-dd HH:mm:ss（ColumnCast 口径，GMT+8）")
    void datetimeDefaultFormat() {
        // 1705285800000L = 2024-01-15T02:30:00Z = 2024-01-15 10:30:00 GMT+8
        Record record = TestRecords.row(1L, "a", 1.0d, true, new java.util.Date(1705285800000L));
        String content = writeRecords(baseConfig(""), Arrays.asList(record), TestCollectors.noDirty());
        JSONObject obj = JSON.parseObject(lines(content).get(0));
        assertEquals("2024-01-15 10:30:00", obj.getString("ts"));
    }

    // ---------------------------------------------------------------- BYTES

    @Test
    @DisplayName("BYTES 默认 base64；hex 可配；roundtrip 字节相等")
    void bytesBase64AndHex() throws Exception {
        byte[] bytes = new byte[]{0, 1, 2, (byte) 0xFF, (byte) 0xFE};
        Record record = TestRecords.record();
        record.addColumn(new LongColumn(1L));
        record.addColumn(new BytesColumn(bytes));
        record.addColumn(new DoubleColumn("1.0"));
        record.addColumn(new StringColumn("true"));
        record.addColumn(new StringColumn("2024-01-15"));

        String content = writeRecords(baseConfig(""), Arrays.asList(record), TestCollectors.noDirty());
        String encoded = JSON.parseObject(lines(content).get(0)).getString("name");
        assertArrayEquals(bytes, Base64.decodeBase64(encoded));

        content = writeRecords(baseConfig("\"byteEncoding\":\"hex\""), Arrays.asList(record), TestCollectors.noDirty());
        encoded = JSON.parseObject(lines(content).get(0)).getString("name");
        assertEquals("000102fffe", encoded);
        assertArrayEquals(bytes, Hex.decodeHex(encoded.toCharArray()));
    }

    @Test
    @DisplayName("jsonl 下 byteEncoding 非法值校验期报错")
    void invalidByteEncodingRejected() {
        Configuration conf = Configuration.from(baseConfig("\"byteEncoding\":\"utf-8\""));
        assertThrows(DataXException.class, () -> UnstructuredStorageWriterUtil.validateParameter(conf));
    }

    // ---------------------------------------------------------------- 转义与行分隔

    @Test
    @DisplayName("特殊字符转义：引号/反斜杠/换行不破坏一行一 JSON；中文原样")
    void specialCharsEscaped() {
        Record record = TestRecords.row(1L, "a\"b\\c\nd\te", 1.0d, true, "2024-01-15");
        String content = writeRecords(baseConfig(""), Arrays.asList(record), TestCollectors.noDirty());
        List<String> lines = lines(content);
        assertEquals(1, lines.size(), "值内换行必须转义，不能断行");
        assertEquals("a\"b\\c\nd\te", JSON.parseObject(lines.get(0)).getString("name"));
        assertTrue(lines.get(0).contains("中文") || !lines.get(0).contains("\\u"));
    }

    @Test
    @DisplayName("escapeNoneAscii=true：中文与 \\u2028 全部转义；默认原样输出")
    void escapeNoneAscii() {
        Record record = TestRecords.row(1L, "中\u2028文", 1.0d, true, "2024-01-15");
        String content = writeRecords(baseConfig("\"escapeNoneAscii\":true"), Arrays.asList(record), TestCollectors.noDirty());
        String line = lines(content).get(0);
        assertFalse(line.contains("中"), line);
        assertFalse(line.contains("\u2028"), line);
        assertTrue(line.contains("\\u2028"), line);
        assertEquals("中\u2028文", JSON.parseObject(line).getString("name"));

        content = writeRecords(baseConfig(""), Arrays.asList(record), TestCollectors.noDirty());
        line = lines(content).get(0);
        assertTrue(line.contains("中"), line);
        assertTrue(line.contains("\u2028"), "默认不转义 \\u2028（合法 JSON）");
    }

    @Test
    @DisplayName("lineDelimiter 可配；默认 \\n")
    void lineDelimiter() {
        Record record = TestRecords.row(1L, "a", 1.0d, true, "2024-01-15");
        String content = writeRecords(baseConfig(""), Arrays.asList(record, record), TestCollectors.noDirty());
        assertTrue(content.endsWith("\n"));
        assertEquals(2, lines(content).size());

        content = writeRecords(baseConfig("\"lineDelimiter\":\"\\r\\n\""), Arrays.asList(record), TestCollectors.noDirty());
        assertTrue(content.endsWith("\r\n"));
    }

    // ---------------------------------------------------------------- 空记录与脏数据

    @Test
    @DisplayName("空 record 写出 {}；header 空数组校验期报错")
    void emptyRecordWritesEmptyObject() {
        // header 空数组会被校验拦（必填）
        String config = "{\"writeMode\":\"append\",\"fileFormat\":\"jsonl\",\"header\":[]}";
        Configuration conf = Configuration.from(config);
        assertThrows(DataXException.class, () -> UnstructuredStorageWriterUtil.validateParameter(conf));

        // 空 map 语义通过 JsonlWriterImpl 直接验证
        StringWriter sw = new StringWriter();
        UnstructuredWriter writer = TextCsvWriterManager.produceJsonlWriter(
                sw, Arrays.asList("a"), Configuration.from("{\"writeMode\":\"append\"}"));
        try {
            ((JsonlWriterImpl) writer).writeOneJsonlRecord(new java.util.LinkedHashMap<String, Object>());
        } catch (java.io.IOException e) {
            throw new RuntimeException(e);
        }
        assertEquals("{}\n", sw.toString());
    }

    @Test
    @DisplayName("列数与 header 不匹配：该条计入脏数据，其余记录正常写出")
    void columnCountMismatchIsDirty() {
        Record good = TestRecords.row(1L, "a", 1.0d, true, "2024-01-15");
        Record bad = TestRecords.row(2L, "b");
        TestCollectors.Counting collector = TestCollectors.counting();
        String content = writeRecords(baseConfig(""), Arrays.asList(bad, good), collector);
        assertEquals(1, collector.getDirtyCount());
        assertEquals(1, lines(content).size());
        assertEquals(1L, JSON.parseObject(lines(content).get(0)).getLongValue("id"));
    }

    @Test
    @DisplayName("复用 map：多条记录不串数据（含 null 列位置变化），脏数据后下一条仍正确")
    void reusableMapNoCrossRecordLeak() {
        // 第一条 name=null，第二条 name=\"b\"，第三条又 null：复用 map 必须每次 clear，不能残留上一条的值
        Record r1 = TestRecords.row(1L, null, 1.0d, true, "2024-01-15");
        Record r2 = TestRecords.row(2L, "b", 2.0d, false, "2024-02-20");
        Record r3 = TestRecords.row(3L, null, 3.0d, true, "2024-03-15");
        Record bad = TestRecords.row(4L, "x"); // 列数不足 → 脏数据
        Record r5 = TestRecords.row(5L, "e", 5.0d, false, "2024-05-15");
        TestCollectors.Counting collector = TestCollectors.counting();
        String content = writeRecords(baseConfig(""), Arrays.asList(r1, r2, r3, bad, r5), collector);
        List<String> lines = lines(content);
        assertEquals(4, lines.size());
        assertEquals(1, collector.getDirtyCount());
        assertNull(JSON.parseObject(lines.get(0)).get("name"));
        assertEquals("b", JSON.parseObject(lines.get(1)).getString("name"));
        assertNull(JSON.parseObject(lines.get(2)).get("name"));
        assertEquals("e", JSON.parseObject(lines.get(3)).getString("name"));
        assertEquals(5L, JSON.parseObject(lines.get(3)).getLongValue("id"));
    }

    @Test
    @DisplayName("复用 map：writeNullKey=false 稀疏模式下多条记录不串 key")
    void reusableSparseMapNoLeak() {
        Record r1 = TestRecords.row(1L, null, 1.0d, true, "2024-01-15");
        Record r2 = TestRecords.row(2L, "b", 2.0d, false, "2024-02-20");
        Record r3 = TestRecords.row(3L, null, 3.0d, true, "2024-03-15");
        String content = writeRecords(baseConfig("\"writeNullKey\":false"),
                Arrays.asList(r1, r2, r3), TestCollectors.noDirty());
        List<String> lines = lines(content);
        assertEquals(3, lines.size());
        assertFalse(JSON.parseObject(lines.get(0)).containsKey("name"));
        assertTrue(JSON.parseObject(lines.get(1)).containsKey("name"));
        assertFalse(JSON.parseObject(lines.get(2)).containsKey("name"), "第三条 name 又为 null，不能残留第二条的 key");
    }

    // ---------------------------------------------------------------- 校验

    @Test
    @DisplayName("header 缺失/空白/重复：校验期报错（修 #2315 NPE）")
    void headerValidation() {
        // 缺失（getList 返回 null，#2315 在这里 NPE）
        final Configuration conf1 = Configuration.from("{\"writeMode\":\"append\",\"fileFormat\":\"jsonl\"}");
        assertThrows(DataXException.class, () -> UnstructuredStorageWriterUtil.validateParameter(conf1));
        // 空数组
        final Configuration conf2 = Configuration.from("{\"writeMode\":\"append\",\"fileFormat\":\"jsonl\",\"header\":[]}");
        assertThrows(DataXException.class, () -> UnstructuredStorageWriterUtil.validateParameter(conf2));
        // 重复
        final Configuration conf3 = Configuration.from("{\"writeMode\":\"append\",\"fileFormat\":\"jsonl\",\"header\":[\"a\",\"a\"]}");
        assertThrows(DataXException.class, () -> UnstructuredStorageWriterUtil.validateParameter(conf3));
        // 空白
        final Configuration conf4 = Configuration.from("{\"writeMode\":\"append\",\"fileFormat\":\"jsonl\",\"header\":[\"a\",\"\"]}");
        assertThrows(DataXException.class, () -> UnstructuredStorageWriterUtil.validateParameter(conf4));
    }

    @Test
    @DisplayName("column 长度/name 与 header 对齐校验；非法 dateFormat pattern 报错")
    void columnValidation() {
        // 长度不齐
        final Configuration conf1 = Configuration.from(baseConfig("\"column\":[{}]"));
        assertThrows(DataXException.class, () -> UnstructuredStorageWriterUtil.validateParameter(conf1));
        // name 不匹配
        final Configuration conf2 = Configuration.from(baseConfig("\"column\":[{\"name\":\"wrong\"},{},{},{},{}]"));
        assertThrows(DataXException.class, () -> UnstructuredStorageWriterUtil.validateParameter(conf2));
        // 非法 pattern
        final Configuration conf3 = Configuration.from(baseConfig("\"column\":[{},{},{},{},{\"dateFormat\":\"yyyy-QQQQ-invalid\"}]"));
        assertThrows(DataXException.class, () -> UnstructuredStorageWriterUtil.validateParameter(conf3));
        // 插件级非法 pattern
        final Configuration conf4 = Configuration.from(baseConfig("\"dateFormat\":\"yyyy-QQQQ-invalid\""));
        assertThrows(DataXException.class, () -> UnstructuredStorageWriterUtil.validateParameter(conf4));
        // name 匹配 + 合法 pattern 通过
        Configuration conf5 = Configuration.from(baseConfig("\"column\":[{\"name\":\"id\"},{},{},{},{\"dateFormat\":\"yyyy-MM-dd\"}]"));
        UnstructuredStorageWriterUtil.validateParameter(conf5);
    }

    // ---------------------------------------------------------------- csv/text 回归

    @Test
    @DisplayName("csv/text 既有行为不受影响：null 兜底字面 \"null\"、header 行照常写出")
    void csvTextRegression() {
        Record record = TestRecords.row(1L, null, 1.0d, true, "2024-01-15");
        // text：null → 字面 "null"（transportOneRecord 历史兜底），header 行写出
        Configuration conf = Configuration.from(
                "{\"writeMode\":\"append\",\"fileFormat\":\"text\",\"fieldDelimiter\":\",\",\"header\":[\"id\",\"name\",\"score\",\"enabled\",\"ts\"]}");
        UnstructuredStorageWriterUtil.validateParameter(conf);
        StringWriter sw = new StringWriter();
        BufferedWriter writer = new BufferedWriter(sw);
        UnstructuredWriter unstructuredWriter = UnstructuredStorageWriterUtil.produceUnstructuredWriter("text", conf, writer);
        try {
            unstructuredWriter.writeOneRecord(conf.getList(Key.HEADER, String.class));
            UnstructuredStorageWriterUtil.transportOneRecord(record, null, null,
                    TestCollectors.noDirty(), unstructuredWriter, null);
            writer.flush();
        } catch (java.io.IOException e) {
            throw new RuntimeException(e);
        }
        String[] lines = sw.toString().split("\\r?\\n");
        assertEquals("id,name,score,enabled,ts", lines[0]);
        assertTrue(lines[1].startsWith("1,null,1.0,true,"), lines[1]);
    }
}