package com.alibaba.datax.plugin.unstructuredstorage.reader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * UnstructuredStorageReaderUtil 的 JSON/JSONL 读取链路单元测试。
 *
 * <p>覆盖：fileFormat=json/jsonl 分流、jsonPath 列提取与类型转换、[*] 数组展开、
 * 常量列、nullOrInvalidDataAction（AS_NULL/DEFAULT_VALUE/DIRTY_DATA）、
 * extractFromJsonLines=false 整行透传、column=["*"] 原文输出、gzip 压缩、参数校验。</p>
 */
public class UnstructuredStorageReaderUtilJsonTest {

	private static List<List<String>> read(String content, String jsonConfig) {
		Configuration conf = Configuration.from(jsonConfig);
		// 与 readFromStream 入口一致：column=["*"] 置 null，表示不按列提取
		List<Configuration> column = conf.getListConfiguration(Key.COLUMN);
		if (null != column && 1 == column.size()
				&& "\"*\"".equals(column.get(0).toString())) {
			conf.set(Key.COLUMN, null);
		}
		CollectingRecordSender sender = new CollectingRecordSender();
		TestCollectors.Recording collector = TestCollectors.recording();
		BufferedReader reader = new BufferedReader(new StringReader(content));
		UnstructuredStorageReaderUtil.doReadFromStream(reader, "test", conf, sender, collector);
		assertEquals(0, collector.getDirtyRecords().size(), "不应产生脏数据: " + collector.getDirtyRecords());
		return sender.getRows();
	}

	private static void assertRows(List<List<String>> actual, String[]... expected) {
		assertEquals(expected.length, actual.size(), "记录数不符: " + actual);
		for (int i = 0; i < expected.length; i++) {
			assertEquals(Arrays.asList(expected[i]), actual.get(i), "第 " + i + " 行不符");
		}
	}

	// ---------- JSON 单对象 / 根数组 ----------

	@Test
	@DisplayName("json 单对象：jsonPath 逐列提取（含嵌套路径与常量列），不需要 fieldDelimiter")
	public void testJsonSingleObject() {
		String json = "{\"id\": 1, \"user\": {\"name\": \"Alice\"}, \"score\": 95.5}";
		assertRows(read(json, "{\"fileFormat\":\"json\",\"column\":["
						+ "{\"jsonPath\":\"$.id\",\"type\":\"long\"},"
						+ "{\"jsonPath\":\"$.user.name\",\"type\":\"string\"},"
						+ "{\"jsonPath\":\"$.score\",\"type\":\"double\"},"
						+ "{\"value\":\"const\",\"type\":\"string\"}]}"),
				new String[]{"1", "Alice", "95.5", "const"});
	}

	@Test
	@DisplayName("json 根数组：$[*].x 展开为多行，同前缀多列按下标对齐")
	public void testJsonRootArrayExpansion() {
		String json = "[{\"id\":1,\"name\":\"A\"},{\"id\":2},{\"id\":3,\"name\":\"C\"}]";
		assertRows(read(json, "{\"fileFormat\":\"json\",\"column\":["
						+ "{\"jsonPath\":\"$[*].id\",\"type\":\"long\"},"
						+ "{\"jsonPath\":\"$[*].name\",\"type\":\"string\"}]}"),
				new String[]{"1", "A"},
				new String[]{"2", null},
				new String[]{"3", "C"});
	}

	@Test
	@DisplayName("json：column=[\"*\"] 时整个文件原文作为单列输出")
	public void testJsonWildcardColumn() {
		String json = "{\"id\": 1}\n{\"id\": 2}";
		List<List<String>> rows = read(json, "{\"fileFormat\":\"json\",\"column\":[\"*\"]}");
		assertEquals(1, rows.size());
		assertEquals(1, rows.get(0).size());
		assertEquals("{\"id\": 1}{\"id\": 2}", rows.get(0).get(0));
	}

	@Test
	@DisplayName("json：空文件产出 0 条记录")
	public void testJsonEmptyFile() {
		assertRows(read("", "{\"fileFormat\":\"json\",\"column\":["
				+ "{\"jsonPath\":\"$.id\",\"type\":\"long\"}]}"));
	}

	// ---------- JSONL ----------

	@Test
	@DisplayName("jsonl：逐行提取，空行跳过")
	public void testJsonlLines() {
		String jsonl = "{\"id\": 1, \"name\": \"Alice\"}\n\n{\"id\": 2, \"name\": \"Bob\"}\n";
		assertRows(read(jsonl, "{\"fileFormat\":\"jsonl\",\"column\":["
						+ "{\"jsonPath\":\"$.id\",\"type\":\"long\"},"
						+ "{\"jsonPath\":\"$.name\",\"type\":\"string\"}]}"),
				new String[]{"1", "Alice"},
				new String[]{"2", "Bob"});
	}

	@Test
	@DisplayName("jsonl：extractFromJsonLines=false 时整行原样作为单列输出（含空行）")
	public void testJsonlRawLines() {
		String jsonl = "{\"id\": 1}\n\n{\"id\": 2}\n";
		assertRows(read(jsonl, "{\"fileFormat\":\"jsonl\",\"extractFromJsonLines\":false,"
						+ "\"column\":[{\"type\":\"string\"}]}"),
				new String[]{"{\"id\": 1}"},
				new String[]{""},
				new String[]{"{\"id\": 2}"});
	}

	@Test
	@DisplayName("jsonl：column=[\"*\"] 时逐行原文输出")
	public void testJsonlWildcardColumn() {
		String jsonl = "{\"id\": 1}\n{\"id\": 2}\n";
		assertRows(read(jsonl, "{\"fileFormat\":\"jsonl\",\"column\":[\"*\"]}"),
				new String[]{"{\"id\": 1}"},
				new String[]{"{\"id\": 2}"});
	}

	@Test
	@DisplayName("jsonl：行内 [*] 数组展开为多行，标量列逐行重复")
	public void testJsonlArrayExpansion() {
		String jsonl = "{\"id\": 1, \"items\": [{\"x\": \"a\"}, {\"x\": \"b\"}]}\n"
				+ "{\"id\": 2, \"items\": [{\"x\": \"c\"}]}\n";
		assertRows(read(jsonl, "{\"fileFormat\":\"jsonl\",\"column\":["
						+ "{\"jsonPath\":\"$.id\",\"type\":\"long\"},"
						+ "{\"jsonPath\":\"$.items[*].x\",\"type\":\"string\"}]}"),
				new String[]{"1", "a"},
				new String[]{"1", "b"},
				new String[]{"2", "c"});
	}

	// ---------- 空值策略 ----------

	@Test
	@DisplayName("jsonl：路径未命中默认 AS_NULL；DEFAULT_VALUE 用默认值填充")
	public void testNullOrInvalidDataAction() {
		String jsonl = "{\"id\": 1}\n{\"id\": 2, \"name\": \"Bob\"}\n";
		assertRows(read(jsonl, "{\"fileFormat\":\"jsonl\",\"column\":["
						+ "{\"jsonPath\":\"$.id\",\"type\":\"long\"},"
						+ "{\"jsonPath\":\"$.name\",\"type\":\"string\"},"
						+ "{\"jsonPath\":\"$.missing\",\"type\":\"string\","
						+ " \"nullOrInvalidDataAction\":\"DEFAULT_VALUE\",\"defaultValue\":\"dft\"}]}"),
				new String[]{"1", null, "dft"},
				new String[]{"2", "Bob", "dft"});
	}

	@Test
	@DisplayName("jsonl：DIRTY_DATA 列缺失时该行进脏数据，其它行正常写出")
	public void testDirtyDataAction() {
		String jsonl = "{\"id\": 1}\n{\"id\": 2, \"name\": \"Bob\"}\n";
		Configuration conf = Configuration.from("{\"fileFormat\":\"jsonl\",\"column\":["
				+ "{\"jsonPath\":\"$.id\",\"type\":\"long\"},"
				+ "{\"name\":\"name\",\"jsonPath\":\"$.name\",\"type\":\"string\","
				+ " \"nullOrInvalidDataAction\":\"DIRTY_DATA\"}]}");
		CollectingRecordSender sender = new CollectingRecordSender();
		TestCollectors.Recording collector = TestCollectors.recording();
		UnstructuredStorageReaderUtil.doReadFromStream(
				new BufferedReader(new StringReader(jsonl)), "test", conf, sender, collector);

		assertRows(sender.getRows(), new String[]{"2", "Bob"});
		assertEquals(1, collector.getDirtyRecords().size());
	}

	@Test
	@DisplayName("json：nullFormat 命中的值按 null 处理")
	public void testNullFormat() {
		String json = "{\"id\": 1, \"name\": \"\\\\N\"}";
		assertRows(read(json, "{\"fileFormat\":\"json\",\"nullFormat\":\"\\\\N\",\"column\":["
						+ "{\"jsonPath\":\"$.id\",\"type\":\"long\"},"
						+ "{\"jsonPath\":\"$.name\",\"type\":\"string\"}]}"),
				new String[]{"1", null});
	}

	// ---------- 类型转换 ----------

	@Test
	@DisplayName("json：LONG/DOUBLE/BOOLEAN/DATE 按列 type 转换，DATE 支持 format")
	public void testTypeConversion() {
		Configuration conf = Configuration.from("{\"fileFormat\":\"json\",\"column\":["
				+ "{\"jsonPath\":\"$.id\",\"type\":\"long\"},"
				+ "{\"jsonPath\":\"$.score\",\"type\":\"double\"},"
				+ "{\"jsonPath\":\"$.ok\",\"type\":\"boolean\"},"
				+ "{\"jsonPath\":\"$.day\",\"type\":\"date\",\"format\":\"yyyy-MM-dd\"}]}");
		CollectingRecordSender sender = new CollectingRecordSender();
		UnstructuredStorageReaderUtil.doReadFromStream(
				new BufferedReader(new StringReader(
						"{\"id\":7,\"score\":1.5,\"ok\":true,\"day\":\"2024-01-15\"}")),
				"test", conf, sender, TestCollectors.noDirty());

		List<Record> records = sender.getRecords();
		assertEquals(1, records.size());
		Record r = records.get(0);
		assertEquals(Column.Type.LONG, r.getColumn(0).getType());
		assertEquals(7L, r.getColumn(0).asLong().longValue());
		assertEquals(Column.Type.DOUBLE, r.getColumn(1).getType());
		assertEquals(1.5d, r.getColumn(1).asDouble(), 0.0001d);
		assertEquals(Column.Type.BOOL, r.getColumn(2).getType());
		assertTrue(r.getColumn(2).asBoolean());
		assertEquals(Column.Type.DATE, r.getColumn(3).getType());
	}

	@Test
	@DisplayName("jsonl：类型转换失败的行进脏数据而不是中断任务")
	public void testTypeConversionDirty() {
		String jsonl = "{\"id\": \"abc\"}\n{\"id\": 2}\n";
		Configuration conf = Configuration.from("{\"fileFormat\":\"jsonl\",\"column\":["
				+ "{\"jsonPath\":\"$.id\",\"type\":\"long\"}]}");
		CollectingRecordSender sender = new CollectingRecordSender();
		TestCollectors.Recording collector = TestCollectors.recording();
		UnstructuredStorageReaderUtil.doReadFromStream(
				new BufferedReader(new StringReader(jsonl)), "test", conf, sender, collector);
		assertRows(sender.getRows(), new String[]{"2"});
		assertEquals(1, collector.getDirtyRecords().size());
	}

	// ---------- 压缩 ----------

	@Test
	@DisplayName("json + gzip：readFromStream 按 compress 解压后提取")
	public void testJsonGzip() throws Exception {
		String json = "[{\"id\":1},{\"id\":2}]";
		ByteArrayOutputStream bos = new ByteArrayOutputStream();
		try (GZIPOutputStream gos = new GZIPOutputStream(bos)) {
			gos.write(json.getBytes(StandardCharsets.UTF_8));
		}
		InputStream in = new ByteArrayInputStream(bos.toByteArray());
		Configuration conf = Configuration.from("{\"fileFormat\":\"json\",\"compress\":\"gzip\",\"column\":["
				+ "{\"jsonPath\":\"$[*].id\",\"type\":\"long\"}]}");
		CollectingRecordSender sender = new CollectingRecordSender();
		UnstructuredStorageReaderUtil.readFromStream(in, "test.json.gz", conf, sender, TestCollectors.noDirty());
		assertRows(sender.getRows(), new String[]{"1"}, new String[]{"2"});
	}

	// ---------- 参数校验 ----------

	@Test
	@DisplayName("json/jsonl：validateParameter 不要求 fieldDelimiter，jsonPath 列校验通过")
	public void testValidateJsonColumns() {
		Configuration conf = Configuration.from("{\"fileFormat\":\"jsonl\",\"column\":["
				+ "{\"jsonPath\":\"$.id\",\"type\":\"long\"},"
				+ "{\"value\":\"c\",\"type\":\"string\"}]}");
		UnstructuredStorageReaderUtil.validateParameter(conf);
	}

	@Test
	@DisplayName("json/jsonl：列既无 jsonPath 也无 value 时报错")
	public void testValidateJsonColumnMissingPath() {
		Configuration conf = Configuration.from("{\"fileFormat\":\"json\",\"column\":["
				+ "{\"index\":0,\"type\":\"long\"}]}");
		assertThrows(DataXException.class,
				() -> UnstructuredStorageReaderUtil.validateParameter(conf));
	}

	@Test
	@DisplayName("json/jsonl：extractFromJsonLines=false 时列配置不参与校验")
	public void testValidateJsonRawLines() {
		Configuration conf = Configuration.from("{\"fileFormat\":\"jsonl\",\"extractFromJsonLines\":false,"
				+ "\"column\":[{\"type\":\"string\"}]}");
		UnstructuredStorageReaderUtil.validateParameter(conf);
	}

	@Test
	@DisplayName("csv/text 校验行为不变：fieldDelimiter 仍必填")
	public void testValidateCsvUnchanged() {
		Configuration conf = Configuration.from("{\"column\":[{\"index\":0,\"type\":\"long\"}]}");
		assertThrows(DataXException.class,
				() -> UnstructuredStorageReaderUtil.validateParameter(conf));
	}
}