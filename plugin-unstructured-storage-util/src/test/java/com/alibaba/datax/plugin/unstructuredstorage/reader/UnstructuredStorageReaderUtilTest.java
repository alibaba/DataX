package com.alibaba.datax.plugin.unstructuredstorage.reader;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import com.alibaba.datax.common.testsupport.ResetStaticsExtension;

import java.io.BufferedReader;
import java.io.StringReader;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * UnstructuredStorageReaderUtil 分隔符相关单元测试。
 *
 * <p>重点验证：单字符分隔符行为与历史版本一致（含 fileFormat=text 时仍走 CsvReader）；
 * 多字符分隔符仅支持 fileFormat=text（csv 仍只支持单字符）；useMultiCharDelimiter 开关与空分隔符校验。</p>
 */
public class UnstructuredStorageReaderUtilTest {

	/** csvReaderConfigMap 是静态共享配置：用例前快照、用例后还原，避免用例间相互影响。 */
	@RegisterExtension
	static ResetStaticsExtension resetStatics = ResetStaticsExtension.of(UnstructuredStorageReaderUtil.class);

	private static List<List<String>> read(String content, String jsonConfig) {
		Configuration conf = Configuration.from(jsonConfig);
		CollectingRecordSender sender = new CollectingRecordSender();
		TestCollectors.Recording collector = TestCollectors.recording();
		BufferedReader reader = new BufferedReader(new StringReader(content));
		UnstructuredStorageReaderUtil.doReadFromStream(reader, "test", conf, sender, collector);
		return sender.getRows();
	}

	private static void assertRows(List<List<String>> actual, String[]... expected) {
		assertEquals(expected.length, actual.size(), "记录数不符: " + actual);
		for (int i = 0; i < expected.length; i++) {
			assertEquals(Arrays.asList(expected[i]), actual.get(i), "第 " + i + " 行不符");
		}
	}

	// ---------- 单字符回归 ----------

	@Test
	@DisplayName("单字符逗号分隔符：基本切分与引号字段（行为不变）")
	public void testSingleCharRegression() {
		assertRows(read("a,b,c\n1,2,3", "{\"fieldDelimiter\":\",\"}"),
				new String[]{"a", "b", "c"}, new String[]{"1", "2", "3"});
		assertRows(read("\"a,b\",c", "{\"fieldDelimiter\":\",\"}"),
				new String[]{"a,b", "c"});
	}

	@Test
	@DisplayName("未配置分隔符时使用默认逗号")
	public void testDefaultDelimiter() {
		assertRows(read("a,b,c", "{}"), new String[]{"a", "b", "c"});
	}

	@Test
	@DisplayName("单字符分隔符即使 fileFormat=text 仍走 CsvReader（行为不变）")
	public void testSingleCharIgnoresFileFormat() {
		assertRows(read("\"a,b\",c", "{\"fieldDelimiter\":\",\",\"fileFormat\":\"text\"}"),
				new String[]{"a,b", "c"});
	}

	// ---------- 多字符仅限 TEXT ----------

	@Test
	@DisplayName("多字符 TEXT：按整串切分，引号按普通数据处理")
	public void testMultiCharText() {
		assertRows(read("a||b||c\n\"x||y\"||z", "{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\"}"),
				new String[]{"a", "b", "c"}, new String[]{"\"x", "y\"", "z"});
	}

	@Test
	@DisplayName("多字符 TEXT：保留空字段")
	public void testMultiCharTextPreserveEmpty() {
		assertRows(read("a||||b", "{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\"}"),
				new String[]{"a", "", "b"});
	}

	@Test
	@DisplayName("多字符 TEXT：行尾有/无分隔符")
	public void testMultiCharTextTrailing() {
		assertRows(read("a||b||", "{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\"}"),
				new String[]{"a", "b", ""});
		assertRows(read("a||b", "{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\"}"),
				new String[]{"a", "b"});
	}

	@Test
	@DisplayName("多字符 TEXT：skipHeader 跳过首行")
	public void testMultiCharTextSkipHeader() {
		assertRows(read("h1||h2\na||b", "{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\",\"skipHeader\":true}"),
				new String[]{"a", "b"});
	}

	@Test
	@DisplayName("多字符 TEXT：数据中单独出现分隔符首字符不被误切")
	public void testMultiCharTextPartialDelimiter() {
		assertRows(read("a|b||c", "{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\"}"),
				new String[]{"a|b", "c"});
	}

	@Test
	@DisplayName("多字符分隔符在 CSV（默认 fileFormat）下报错")
	public void testMultiCharCsvRejects() {
		assertThrows(DataXException.class, () -> read("a||b", "{\"fieldDelimiter\":\"||\"}"));
		assertThrows(DataXException.class,
				() -> read("a||b", "{\"fieldDelimiter\":\"||\",\"fileFormat\":\"csv\"}"));
	}

	@Test
	@DisplayName("多字符 TEXT：默认跳过空行")
	public void testMultiCharTextSkipsEmptyLines() {
		assertRows(read("a||b\n\nc||d", "{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\"}"),
				new String[]{"a", "b"}, new String[]{"c", "d"});
	}

	@Test
	@DisplayName("多字符 TEXT：CRLF 换行正常分记录")
	public void testMultiCharTextCrlf() {
		assertRows(read("a||b\r\nc||d", "{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\"}"),
				new String[]{"a", "b"}, new String[]{"c", "d"});
	}

	@Test
	@DisplayName("多字符 TEXT：按 column index/type 读取并做类型转换")
	public void testMultiCharTextWithColumnType() {
		assertRows(read("a||123", "{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\","
				+ "\"column\":[{\"index\":0,\"type\":\"string\"},{\"index\":1,\"type\":\"long\"}]}"),
				new String[]{"a", "123"});
	}

	@Test
	@DisplayName("多字符 TEXT：nullFormat 命中的列读为 null")
	public void testMultiCharTextNullFormat() {
		assertRows(read("a||\\N", "{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\",\"nullFormat\":\"\\\\N\"}"),
				new String[]{"a", null});
	}

	@Test
	@DisplayName("多字符 TEXT：列越界按脏数据收集而非中断")
	public void testMultiCharTextColumnOverflowDirty() {
		Configuration conf = Configuration.from("{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\","
				+ "\"column\":[{\"index\":5,\"type\":\"string\"}]}");
		CollectingRecordSender sender = new CollectingRecordSender();
		TestCollectors.Recording collector = TestCollectors.recording();
		UnstructuredStorageReaderUtil.doReadFromStream(new BufferedReader(new StringReader("a||b")),
				"test", conf, sender, collector);
		assertEquals(0, sender.getRows().size());
		assertEquals(1, collector.getDirtyRecords().size());
	}

	// ---------- 校验 ----------

	@Test
	@DisplayName("useMultiCharDelimiter=false 时 TEXT 多字符分隔符也报错")
	public void testDisableMultiCharRejects() {
		assertThrows(DataXException.class,
				() -> read("a||b", "{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\",\"useMultiCharDelimiter\":false}"));
	}

	@Test
	@DisplayName("空分隔符报错")
	public void testEmptyDelimiterRejects() {
		assertThrows(DataXException.class, () -> read("a,b", "{\"fieldDelimiter\":\"\"}"));
	}

	@Test
	@DisplayName("validateDelimiterValue：null/单字符放行；多字符仅 text 放行；空串与关闭开关拒绝")
	public void testValidateDelimiterValue() {
		Configuration conf = Configuration.from("{}");
		UnstructuredStorageReaderUtil.validateDelimiterValue(conf, null);
		UnstructuredStorageReaderUtil.validateDelimiterValue(conf, ",");
		// 默认 fileFormat=csv，多字符拒绝
		assertThrows(DataXException.class,
				() -> UnstructuredStorageReaderUtil.validateDelimiterValue(conf, "||"));
		assertThrows(DataXException.class,
				() -> UnstructuredStorageReaderUtil.validateDelimiterValue(conf, ""));

		Configuration text = Configuration.from("{\"fileFormat\":\"text\"}");
		UnstructuredStorageReaderUtil.validateDelimiterValue(text, "||");

		Configuration disabled = Configuration.from("{\"fileFormat\":\"text\",\"useMultiCharDelimiter\":false}");
		UnstructuredStorageReaderUtil.validateDelimiterValue(disabled, ",");
		assertThrows(DataXException.class,
				() -> UnstructuredStorageReaderUtil.validateDelimiterValue(disabled, "||"));
	}

	@Test
	@DisplayName("validateFieldDelimiter：必填校验保留；多字符仅 text 放行")
	public void testValidateFieldDelimiter() {
		assertThrows(DataXException.class,
				() -> UnstructuredStorageReaderUtil.validateFieldDelimiter(Configuration.from("{}")));
		UnstructuredStorageReaderUtil.validateFieldDelimiter(
				Configuration.from("{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\"}"));
		assertThrows(DataXException.class,
				() -> UnstructuredStorageReaderUtil.validateFieldDelimiter(Configuration.from("{\"fieldDelimiter\":\"||\"}")));
	}

	// ---------- 工具方法 ----------

	@Test
	@DisplayName("splitOneLine(String,String) 单字符保持原有行为（丢弃空列）")
	public void testSplitOneLineSingleCharRegression() {
		assertArrayEquals(new String[]{"a", "b"}, UnstructuredStorageReaderUtil.splitOneLine("a,,b", ","));
		assertArrayEquals(new String[]{"a", "b"}, UnstructuredStorageReaderUtil.splitOneLine("a,b,", ","));
	}

	@Test
	@DisplayName("splitOneLine(String,String) 多字符整串切分并保留空字段")
	public void testSplitOneLineString() {
		assertArrayEquals(new String[]{"a", "b", ""},
				UnstructuredStorageReaderUtil.splitOneLine("a||b||", "||"));
		assertArrayEquals(new String[]{"a", "", "b"},
				UnstructuredStorageReaderUtil.splitOneLine("a||||b", "||"));
	}

	@Test
	@DisplayName("transportOneRecord(line) 多字符按整串切分，单字符行为不变")
	public void testTransportOneRecordLine() {
		CollectingRecordSender sender = new CollectingRecordSender();
		TestCollectors.Recording collector = TestCollectors.recording();
		UnstructuredStorageReaderUtil.transportOneRecord(sender,
				Configuration.from("{\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\"}"), collector, "a||b||");
		assertEquals(Arrays.asList("a", "b", ""), sender.getRows().get(0));

		CollectingRecordSender sender2 = new CollectingRecordSender();
		UnstructuredStorageReaderUtil.transportOneRecord(sender2,
				Configuration.from("{\"fieldDelimiter\":\",\"}"), collector, "a,b");
		assertEquals(Arrays.asList("a", "b"), sender2.getRows().get(0));
	}
}
