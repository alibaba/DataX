package com.alibaba.datax.plugin.reader.txtfilereader;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * TxtFileReader.Job 分隔符校验单元测试（issue #2357）。
 *
 * <p>验证 fieldDelimiter 多字符仅支持 fileFormat=text；单字符与缺省行为不变；空分隔符报错；
 * useMultiCharDelimiter=false 时回到仅支持单字符的旧行为。</p>
 */
public class TxtFileReaderJobDelimiterTest {

	private static final String EXISTING_PATH = System.getProperty("java.io.tmpdir");

	private static TxtFileReader.Job jobWith(String parameterJson) {
		TxtFileReader.Job job = new TxtFileReader.Job();
		job.setPluginJobConf(Configuration.from(parameterJson));
		return job;
	}

	@Test
	@DisplayName("单字符分隔符校验通过（行为不变）")
	public void testSingleCharAccepted() {
		assertDoesNotThrow(() -> jobWith(
				"{\"path\":\"" + EXISTING_PATH + "\",\"fieldDelimiter\":\",\"}").init());
	}

	@Test
	@DisplayName("缺省分隔符校验通过（行为不变）")
	public void testDefaultDelimiterAccepted() {
		assertDoesNotThrow(() -> jobWith(
				"{\"path\":\"" + EXISTING_PATH + "\"}").init());
	}

	@Test
	@DisplayName("多字符分隔符在 fileFormat=text 下校验通过")
	public void testMultiCharAccepted() {
		assertDoesNotThrow(() -> jobWith(
				"{\"path\":\"" + EXISTING_PATH + "\",\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\"}").init());
		assertDoesNotThrow(() -> jobWith(
				"{\"path\":\"" + EXISTING_PATH + "\",\"fieldDelimiter\":\"|@|\",\"fileFormat\":\"text\"}").init());
	}

	@Test
	@DisplayName("多字符分隔符在 CSV（默认 fileFormat）下报错")
	public void testMultiCharCsvRejected() {
		assertThrows(DataXException.class, () -> jobWith(
				"{\"path\":\"" + EXISTING_PATH + "\",\"fieldDelimiter\":\"||\"}").init());
		assertThrows(DataXException.class, () -> jobWith(
				"{\"path\":\"" + EXISTING_PATH + "\",\"fieldDelimiter\":\"||\",\"fileFormat\":\"csv\"}").init());
	}

	@Test
	@DisplayName("空分隔符报错")
	public void testEmptyDelimiterRejected() {
		assertThrows(DataXException.class, () -> jobWith(
				"{\"path\":\"" + EXISTING_PATH + "\",\"fieldDelimiter\":\"\"}").init());
	}

	@Test
	@DisplayName("useMultiCharDelimiter=false 时 TEXT 多字符分隔符也报错")
	public void testMultiCharRejectedWhenDisabled() {
		assertThrows(DataXException.class, () -> jobWith(
				"{\"path\":\"" + EXISTING_PATH + "\",\"fieldDelimiter\":\"||\",\"fileFormat\":\"text\",\"useMultiCharDelimiter\":false}").init());
	}

	@Test
	@DisplayName("useMultiCharDelimiter=false 时单字符分隔符仍通过")
	public void testSingleCharAcceptedWhenDisabled() {
		assertDoesNotThrow(() -> jobWith(
				"{\"path\":\"" + EXISTING_PATH + "\",\"fieldDelimiter\":\",\",\"useMultiCharDelimiter\":false}").init());
	}
}
