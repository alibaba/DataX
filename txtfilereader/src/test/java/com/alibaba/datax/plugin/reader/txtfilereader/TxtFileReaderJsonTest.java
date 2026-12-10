package com.alibaba.datax.plugin.reader.txtfilereader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TxtFileReader 读取 JSON/JSONL 文件的端到端单元测试（issue #2109）。
 *
 * <p>直接驱动 {@link TxtFileReader.Job}/{@link TxtFileReader.Task}：
 * 校验 jsonPath 列配置、根数组与嵌套对象提取、[*] 展开、常量列、
 * extractFromJsonLines=false 整行透传与 gzip 压缩 json。</p>
 */
public class TxtFileReaderJsonTest {

	@TempDir
	Path tempDir;

	private List<Record> read(String parameterJson) throws Exception {
		TxtFileReader.Job job = new TxtFileReader.Job();
		job.setPluginJobConf(Configuration.from(parameterJson));
		job.init();
		job.prepare();
		List<Configuration> slices = job.split(1);

		CollectingRecordSender sender = new CollectingRecordSender();
		for (Configuration slice : slices) {
			TxtFileReader.Task task = new TxtFileReader.Task();
			task.setPluginJobConf(slice);
			task.init();
			task.startRead(sender);
		}
		return sender.getRecords();
	}

	private String path(String fileName) {
		return tempDir.resolve(fileName).toString().replace("\\", "\\\\");
	}

	private void write(String fileName, String content) throws Exception {
		Files.write(tempDir.resolve(fileName), content.getBytes(StandardCharsets.UTF_8));
	}

	private static void assertRow(Record record, String... expected) {
		assertEquals(expected.length, record.getColumnNumber());
		for (int i = 0; i < expected.length; i++) {
			Column column = record.getColumn(i);
			assertEquals(expected[i], column == null ? null : column.asString(),
					"第 " + i + " 列不符");
		}
	}

	// ---------- Job 校验 ----------

	@Test
	@DisplayName("json：jsonPath 列 + 常量列校验通过，不要求 fieldDelimiter")
	public void testJobAcceptsJsonColumns() throws Exception {
		write("a.json", "{\"id\":1}");
		assertDoesNotThrow(() -> read("{\"path\":[\"" + path("a.json") + "\"],"
				+ "\"fileFormat\":\"json\",\"column\":["
				+ "{\"jsonPath\":\"$.id\",\"type\":\"long\"},"
				+ "{\"value\":\"c\",\"type\":\"string\"}]}"));
	}

	@Test
	@DisplayName("json：列既无 jsonPath 也无 value 时报错")
	public void testJobRejectsColumnWithoutPath() throws Exception {
		write("a.json", "{\"id\":1}");
		assertThrows(DataXException.class, () -> read(
				"{\"path\":[\"" + path("a.json") + "\"],"
						+ "\"fileFormat\":\"json\",\"column\":[{\"index\":0,\"type\":\"long\"}]}"));
	}

	@Test
	@DisplayName("csv 校验行为不变：jsonPath 列在默认 fileFormat 下仍报错")
	public void testJobCsvUnchanged() throws Exception {
		write("a.csv", "1,2");
		assertThrows(DataXException.class, () -> read(
				"{\"path\":[\"" + path("a.csv") + "\"],\"fieldDelimiter\":\",\","
						+ "\"column\":[{\"jsonPath\":\"$.id\",\"type\":\"long\"}]}"));
	}

	// ---------- JSON 读取 ----------

	@Test
	@DisplayName("json 单对象：嵌套路径提取 + 类型转换 + 常量列")
	public void testReadJsonObject() throws Exception {
		write("order.json", "{\"orderId\":\"ORD001\",\"customer\":\"张三\",\"amount\":150.50,"
				+ "\"detail\":{\"status\":\"已发货\"}}");
		List<Record> records = read("{\"path\":[\"" + path("order.json") + "\"],"
				+ "\"fileFormat\":\"json\",\"column\":["
				+ "{\"jsonPath\":\"$.orderId\",\"type\":\"string\"},"
				+ "{\"jsonPath\":\"$.customer\",\"type\":\"string\"},"
				+ "{\"jsonPath\":\"$.amount\",\"type\":\"double\"},"
				+ "{\"jsonPath\":\"$.detail.status\",\"type\":\"string\"},"
				+ "{\"value\":\"src\",\"type\":\"string\"}]}");

		assertEquals(1, records.size());
		assertRow(records.get(0), "ORD001", "张三", "150.50", "已发货", "src");
		assertEquals(Column.Type.DOUBLE, records.get(0).getColumn(2).getType());
	}

	@Test
	@DisplayName("json 根数组：$[*] 多列按下标对齐展开，缺失字段为 null")
	public void testReadJsonRootArray() throws Exception {
		write("orders.json", "[{\"orderId\":\"A1\",\"amount\":1.5},"
				+ "{\"orderId\":\"A2\"},{\"orderId\":\"A3\",\"amount\":3.0}]");
		List<Record> records = read("{\"path\":[\"" + path("orders.json") + "\"],"
				+ "\"fileFormat\":\"json\",\"column\":["
				+ "{\"jsonPath\":\"$[*].orderId\",\"type\":\"string\"},"
				+ "{\"jsonPath\":\"$[*].amount\",\"type\":\"double\"}]}");

		assertEquals(3, records.size());
		assertRow(records.get(0), "A1", "1.5");
		assertRow(records.get(1), "A2", null);
		assertRow(records.get(2), "A3", "3.0");
	}

	@Test
	@DisplayName("json 多文件：通配符路径下每个文件独立提取")
	public void testReadMultipleJsonFiles() throws Exception {
		write("o1.json", "{\"id\":1}");
		write("o2.json", "{\"id\":2}");
		List<Record> records = read("{\"path\":[\"" + path("*.json") + "\"],"
				+ "\"fileFormat\":\"json\",\"column\":[{\"jsonPath\":\"$.id\",\"type\":\"long\"}]}");
		assertEquals(2, records.size());
	}

	@Test
	@DisplayName("json + gzip：压缩文件正常解压提取")
	public void testReadJsonGzip() throws Exception {
		String json = "[{\"id\":1},{\"id\":2}]";
		ByteArrayOutputStream bos = new ByteArrayOutputStream();
		try (OutputStream gos = new GZIPOutputStream(bos)) {
			gos.write(json.getBytes(StandardCharsets.UTF_8));
		}
		Files.write(tempDir.resolve("z.json.gz"), bos.toByteArray());

		List<Record> records = read("{\"path\":[\"" + path("z.json.gz") + "\"],"
				+ "\"fileFormat\":\"json\",\"compress\":\"gzip\","
				+ "\"column\":[{\"jsonPath\":\"$[*].id\",\"type\":\"long\"}]}");
		assertEquals(2, records.size());
		assertRow(records.get(0), "1");
		assertRow(records.get(1), "2");
	}

	// ---------- JSONL 读取 ----------

	@Test
	@DisplayName("jsonl：逐行 jsonPath 提取，含空行与嵌套数组展开")
	public void testReadJsonl() throws Exception {
		write("users.jsonl", "{\"id\":1,\"items\":[{\"x\":\"a\"},{\"x\":\"b\"}]}\n"
				+ "\n"
				+ "{\"id\":2,\"items\":[{\"x\":\"c\"}]}\n");
		List<Record> records = read("{\"path\":[\"" + path("users.jsonl") + "\"],"
				+ "\"fileFormat\":\"jsonl\",\"column\":["
				+ "{\"jsonPath\":\"$.id\",\"type\":\"long\"},"
				+ "{\"jsonPath\":\"$.items[*].x\",\"type\":\"string\"}]}");

		assertEquals(3, records.size());
		assertRow(records.get(0), "1", "a");
		assertRow(records.get(1), "1", "b");
		assertRow(records.get(2), "2", "c");
	}

	@Test
	@DisplayName("jsonl：extractFromJsonLines=false 时整行原样输出为单列")
	public void testReadJsonlRaw() throws Exception {
		write("raw.jsonl", "{\"id\":1}\n{\"id\":2}\n");
		List<Record> records = read("{\"path\":[\"" + path("raw.jsonl") + "\"],"
				+ "\"fileFormat\":\"jsonl\",\"extractFromJsonLines\":false,"
				+ "\"column\":[{\"type\":\"string\"}]}");

		assertEquals(2, records.size());
		assertRow(records.get(0), "{\"id\":1}");
		assertRow(records.get(1), "{\"id\":2}");
	}

	@Test
	@DisplayName("jsonl：column=[\"*\"] 逐行原文输出")
	public void testReadJsonlWildcard() throws Exception {
		write("star.jsonl", "{\"id\":1}\n{\"id\":2}\n");
		List<Record> records = read("{\"path\":[\"" + path("star.jsonl") + "\"],"
				+ "\"fileFormat\":\"jsonl\",\"column\":[\"*\"]}");
		assertEquals(2, records.size());
		assertRow(records.get(0), "{\"id\":1}");
	}

	@Test
	@DisplayName("jsonl：nullOrInvalidDataAction=DEFAULT_VALUE 填充缺失列")
	public void testReadJsonlDefaultValue() throws Exception {
		write("dft.jsonl", "{\"id\":1}\n{\"id\":2,\"name\":\"Bob\"}\n");
		List<Record> records = read("{\"path\":[\"" + path("dft.jsonl") + "\"],"
				+ "\"fileFormat\":\"jsonl\",\"column\":["
				+ "{\"jsonPath\":\"$.id\",\"type\":\"long\"},"
				+ "{\"jsonPath\":\"$.name\",\"type\":\"string\","
				+ " \"nullOrInvalidDataAction\":\"DEFAULT_VALUE\",\"defaultValue\":\"unknown\"}]}");
		assertEquals(2, records.size());
		assertRow(records.get(0), "1", "unknown");
		assertRow(records.get(1), "2", "Bob");
	}
}