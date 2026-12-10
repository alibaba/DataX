package com.alibaba.datax.plugin.unstructuredstorage.reader;

import com.alibaba.datax.common.element.*;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.unstructuredstorage.reader.json.JsonColumnEntry;
import com.alibaba.datax.plugin.unstructuredstorage.reader.json.JsonReaderImpl;
import com.alibaba.datax.plugin.unstructuredstorage.reader.json.JsonlReaderImpl;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.alibaba.fastjson2.TypeReference;
import com.csvreader.CsvReader;
import org.apache.commons.beanutils.BeanUtils;
import io.airlift.compress.snappy.SnappyCodec;
import io.airlift.compress.snappy.SnappyFramedInputStream;
import org.anarres.lzo.*;
import org.apache.commons.compress.compressors.CompressorInputStream;
import org.apache.commons.compress.compressors.bzip2.BZip2CompressorInputStream;
import org.apache.commons.compress.compressors.gzip.GzipCompressorInputStream;
import org.apache.commons.io.Charsets;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.io.compress.CompressionCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.charset.UnsupportedCharsetException;
import java.text.DateFormat;
import java.util.*;

public class UnstructuredStorageReaderUtil {
	private static final Logger LOG = LoggerFactory
			.getLogger(UnstructuredStorageReaderUtil.class);
	public static HashMap<String, Object> csvReaderConfigMap;

	private UnstructuredStorageReaderUtil() {

	}

	/**
	 * @param inputLine
	 *            输入待分隔字符串
	 * @param delimiter
	 *            字符串分割符
	 * @return 分隔符分隔后的字符串数组，出现异常时返回为null 支持转义，即数据中可包含分隔符
	 * */
	public static String[] splitOneLine(String inputLine, char delimiter) {
		String[] splitedResult = null;
		if (null != inputLine) {
			try {
				CsvReader csvReader = new CsvReader(new StringReader(inputLine));
				csvReader.setDelimiter(delimiter);

				setCsvReaderConfig(csvReader);

				if (csvReader.readRecord()) {
					splitedResult = csvReader.getValues();
				}
			} catch (IOException e) {
				// nothing to do
			}
		}
		return splitedResult;
	}

	public static String[] splitBufferedReader(CsvReader csvReader)
			throws IOException {
		String[] splitedResult = null;
		if (csvReader.readRecord()) {
			splitedResult = csvReader.getValues();
		}
		return splitedResult;
	}

	/**
	 * 不支持转义。单字符分隔符保持原有 {@link StringUtils#split(String, String)} 行为（丢弃空列）；
	 * 多字符分隔符按整串切分并保留相邻分隔符之间的空字段，避免把多字符分隔符当成「字符集合」逐字符切分。
	 *
	 * @return 分隔符分隔后的字符串数组
	 * */
	public static String[] splitOneLine(String inputLine, String delimiter) {
		if (null != delimiter && delimiter.length() > 1) {
			return StringUtils.splitByWholeSeparatorPreserveAllTokens(inputLine, delimiter);
		}
		return StringUtils.split(inputLine, delimiter);
	}

	public static void readFromStream(InputStream inputStream, String context,
									  Configuration readerSliceConfig, RecordSender recordSender,
									  TaskPluginCollector taskPluginCollector) {
		String compress = readerSliceConfig.getString(Key.COMPRESS, null);
		if (StringUtils.isBlank(compress)) {
			compress = null;
		}
		String encoding = readerSliceConfig.getString(Key.ENCODING,
				Constant.DEFAULT_ENCODING);
		// handle blank encoding
		if (StringUtils.isBlank(encoding)) {
			encoding = Constant.DEFAULT_ENCODING;
			LOG.warn(String.format("您配置的encoding为[%s], 使用默认值[%s]", encoding,
					Constant.DEFAULT_ENCODING));
		}

		List<Configuration> column = readerSliceConfig
				.getListConfiguration(Key.COLUMN);
		// handle ["*"] -> [], null
		if (null != column && 1 == column.size()
				&& "\"*\"".equals(column.get(0).toString())) {
			readerSliceConfig.set(Key.COLUMN, null);
			column = null;
		}

		BufferedReader reader = null;
		int bufferSize = readerSliceConfig.getInt(Key.BUFFER_SIZE,
				Constant.DEFAULT_BUFFER_SIZE);

		// compress logic
		try {
			if (null == compress) {
				reader = new BufferedReader(new InputStreamReader(inputStream,
						encoding), bufferSize);
			} else {
				// TODO compress
				if ("lzo_deflate".equalsIgnoreCase(compress)) {
					LzoInputStream lzoInputStream = new LzoInputStream(
							inputStream, new LzoDecompressor1x_safe());
					reader = new BufferedReader(new InputStreamReader(
							lzoInputStream, encoding));
				} else if ("lzo".equalsIgnoreCase(compress)) {
					LzoInputStream lzopInputStream = new ExpandLzopInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							lzopInputStream, encoding));
				} else if ("gzip".equalsIgnoreCase(compress)) {
					CompressorInputStream compressorInputStream = new GzipCompressorInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							compressorInputStream, encoding), bufferSize);
				} else if ("bzip2".equalsIgnoreCase(compress)) {
					CompressorInputStream compressorInputStream = new BZip2CompressorInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							compressorInputStream, encoding), bufferSize);
				} else if ("hadoop-snappy".equalsIgnoreCase(compress)) {
					CompressionCodec snappyCodec = new SnappyCodec();
					InputStream snappyInputStream = snappyCodec.createInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							snappyInputStream, encoding));
				} else if ("framing-snappy".equalsIgnoreCase(compress)) {
					InputStream snappyInputStream = new SnappyFramedInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							snappyInputStream, encoding));
				}/* else if ("lzma".equalsIgnoreCase(compress)) {
					CompressorInputStream compressorInputStream = new LZMACompressorInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							compressorInputStream, encoding));
				} *//*else if ("pack200".equalsIgnoreCase(compress)) {
					CompressorInputStream compressorInputStream = new Pack200CompressorInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							compressorInputStream, encoding));
				} *//*else if ("xz".equalsIgnoreCase(compress)) {
					CompressorInputStream compressorInputStream = new XZCompressorInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							compressorInputStream, encoding));
				} else if ("ar".equalsIgnoreCase(compress)) {
					ArArchiveInputStream arArchiveInputStream = new ArArchiveInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							arArchiveInputStream, encoding));
				} else if ("arj".equalsIgnoreCase(compress)) {
					ArjArchiveInputStream arjArchiveInputStream = new ArjArchiveInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							arjArchiveInputStream, encoding));
				} else if ("cpio".equalsIgnoreCase(compress)) {
					CpioArchiveInputStream cpioArchiveInputStream = new CpioArchiveInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							cpioArchiveInputStream, encoding));
				} else if ("dump".equalsIgnoreCase(compress)) {
					DumpArchiveInputStream dumpArchiveInputStream = new DumpArchiveInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							dumpArchiveInputStream, encoding));
				} else if ("jar".equalsIgnoreCase(compress)) {
					JarArchiveInputStream jarArchiveInputStream = new JarArchiveInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							jarArchiveInputStream, encoding));
				} else if ("tar".equalsIgnoreCase(compress)) {
					TarArchiveInputStream tarArchiveInputStream = new TarArchiveInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							tarArchiveInputStream, encoding));
				}*/
				else if ("zip".equalsIgnoreCase(compress)) {
					ZipCycleInputStream zipCycleInputStream = new ZipCycleInputStream(
							inputStream);
					reader = new BufferedReader(new InputStreamReader(
							zipCycleInputStream, encoding), bufferSize);
				} else {
					throw DataXException
							.asDataXException(
									UnstructuredStorageReaderErrorCode.ILLEGAL_VALUE,
									String.format("仅支持 gzip, bzip2, zip, lzo, lzo_deflate, hadoop-snappy, framing-snappy" +
											"文件压缩格式 , 不支持您配置的文件压缩格式: [%s]", compress));
				}
			}
			UnstructuredStorageReaderUtil.doReadFromStream(reader, context,
					readerSliceConfig, recordSender, taskPluginCollector);
		} catch (UnsupportedEncodingException uee) {
			throw DataXException
					.asDataXException(
							UnstructuredStorageReaderErrorCode.OPEN_FILE_WITH_CHARSET_ERROR,
							String.format("不支持的编码格式 : [%s]", encoding), uee);
		} catch (NullPointerException e) {
			throw DataXException.asDataXException(
					UnstructuredStorageReaderErrorCode.RUNTIME_EXCEPTION,
					"运行时错误, 请联系我们", e);
		}/* catch (ArchiveException e) {
			throw DataXException.asDataXException(
					UnstructuredStorageReaderErrorCode.READ_FILE_IO_ERROR,
					String.format("压缩文件流读取错误 : [%s]", context), e);
		} */catch (IOException e) {
			throw DataXException.asDataXException(
					UnstructuredStorageReaderErrorCode.READ_FILE_IO_ERROR,
					String.format("流读取错误 : [%s]", context), e);
		} finally {
			IOUtils.closeQuietly(reader);
			// closing the reader cascades to the stream, but anything that
			// throws before the reader is built (bad column config, unsupported
			// compress) would otherwise leak the caller's stream.
			if (null == reader) {
				IOUtils.closeQuietly(inputStream);
			}
		}

	}

	public static void doReadFromStream(BufferedReader reader, String context,
									Configuration readerSliceConfig, RecordSender recordSender,
									TaskPluginCollector taskPluginCollector) {
		// JSON/JSONL 按 jsonPath 逐条提取，不走分隔符切分链路
		String fileFormat = readerSliceConfig.getString(Key.FILE_FORMAT, Constant.DEFAULT_FILE_FORMAT);
		if (Constant.FILE_FORMAT_JSON.equalsIgnoreCase(fileFormat)
				|| Constant.FILE_FORMAT_JSONL.equalsIgnoreCase(fileFormat)) {
			readJsonFromStream(reader, context, readerSliceConfig, recordSender, taskPluginCollector);
			return;
		}

		String delimiterInStr = readerSliceConfig.getString(Key.FIELD_DELIMITER);
		validateDelimiterValue(readerSliceConfig, delimiterInStr);
		if (null == delimiterInStr) {
			LOG.warn(String.format("您没有配置列分隔符, 使用默认值[%s]",
					Constant.DEFAULT_FIELD_DELIMITER));
		}

		// 单字符分隔符（含未配置时的默认值）始终走原有 CsvReader 路径，行为不变；
		// 多字符分隔符仅支持 fileFormat=text（validateDelimiterValue 已校验），按整串切分。
		boolean multiCharDelimiter = null != delimiterInStr && delimiterInStr.length() > 1;
		if (multiCharDelimiter) {
			readTextWithMultiCharDelimiter(reader, context, readerSliceConfig,
					recordSender, taskPluginCollector, delimiterInStr);
		} else {
			readCsvWithSingleCharDelimiter(reader, context, readerSliceConfig,
					recordSender, taskPluginCollector);
		}
	}

	/**
	 * 单字符分隔符的原有读取路径（javacsv CsvReader），逻辑与历史版本保持一致。
	 */
	private static void readCsvWithSingleCharDelimiter(BufferedReader reader, String context,
									Configuration readerSliceConfig, RecordSender recordSender,
									TaskPluginCollector taskPluginCollector) {
		String encoding = readerSliceConfig.getString(Key.ENCODING,
				Constant.DEFAULT_ENCODING);
		// warn: default value ',', fieldDelimiter could be \n(lineDelimiter)
		// for no fieldDelimiter
		Character fieldDelimiter = readerSliceConfig.getChar(Key.FIELD_DELIMITER,
				Constant.DEFAULT_FIELD_DELIMITER);
		Boolean skipHeader = readerSliceConfig.getBool(Key.SKIP_HEADER,
				Constant.DEFAULT_SKIP_HEADER);
		// warn: no default value '\N'
		String nullFormat = readerSliceConfig.getString(Key.NULL_FORMAT);

		// warn: Configuration -> List<ColumnEntry> for performance
		// List<Configuration> column = readerSliceConfig
		// .getListConfiguration(Key.COLUMN);
		List<ColumnEntry> column = UnstructuredStorageReaderUtil
				.getListColumnEntry(readerSliceConfig, Key.COLUMN);
		CsvReader csvReader  = null;

		// every line logic
		try {
			// TODO lineDelimiter
			if (skipHeader) {
				String fetchLine = reader.readLine();
				LOG.info(String.format("Header line %s has been skiped.",
						fetchLine));
			}
			csvReader = new CsvReader(reader);
			csvReader.setDelimiter(fieldDelimiter);

			setCsvReaderConfig(csvReader);

			String[] parseRows;
			while ((parseRows = UnstructuredStorageReaderUtil
					.splitBufferedReader(csvReader)) != null) {
				UnstructuredStorageReaderUtil.transportOneRecord(recordSender,
						column, parseRows, nullFormat, taskPluginCollector);
			}
		} catch (UnsupportedEncodingException uee) {
			throw DataXException
					.asDataXException(
							UnstructuredStorageReaderErrorCode.OPEN_FILE_WITH_CHARSET_ERROR,
							String.format("不支持的编码格式 : [%s]", encoding), uee);
		} catch (FileNotFoundException fnfe) {
			throw DataXException.asDataXException(
					UnstructuredStorageReaderErrorCode.FILE_NOT_EXISTS,
					String.format("无法找到文件 : [%s]", context), fnfe);
		} catch (IOException ioe) {
			throw DataXException.asDataXException(
					UnstructuredStorageReaderErrorCode.READ_FILE_IO_ERROR,
					String.format("读取文件错误 : [%s]", context), ioe);
		} catch (Exception e) {
			throw DataXException.asDataXException(
					UnstructuredStorageReaderErrorCode.RUNTIME_EXCEPTION,
					String.format("运行时异常 : %s", e.getMessage()), e);
		} finally {
			csvReader.close();
			IOUtils.closeQuietly(reader);
		}
	}

	/**
	 * 多字符分隔符的 TEXT 读取路径：不做引号/转义处理，逐行按完整分隔符切分，保留空字段。
	 */
	private static void readTextWithMultiCharDelimiter(BufferedReader reader, String context,
									Configuration readerSliceConfig, RecordSender recordSender,
									TaskPluginCollector taskPluginCollector, String delimiterInStr) {
		Boolean skipHeader = readerSliceConfig.getBool(Key.SKIP_HEADER,
				Constant.DEFAULT_SKIP_HEADER);
		// warn: no default value '\N'
		String nullFormat = readerSliceConfig.getString(Key.NULL_FORMAT);
		List<ColumnEntry> column = UnstructuredStorageReaderUtil
				.getListColumnEntry(readerSliceConfig, Key.COLUMN);
		try {
			if (skipHeader) {
				String fetchLine = reader.readLine();
				LOG.info(String.format("Header line %s has been skiped.", fetchLine));
			}
			String line;
			while (null != (line = reader.readLine())) {
				if (line.isEmpty()) {
					// 与 CSV 默认 skipEmptyRecords 行为一致，跳过空行
					continue;
				}
				String[] parseRows = StringUtils
						.splitByWholeSeparatorPreserveAllTokens(line, delimiterInStr);
				UnstructuredStorageReaderUtil.transportOneRecord(recordSender,
						column, parseRows, nullFormat, taskPluginCollector);
			}
		} catch (IOException ioe) {
			throw DataXException.asDataXException(
					UnstructuredStorageReaderErrorCode.READ_FILE_IO_ERROR,
					String.format("读取文件错误 : [%s]", context), ioe);
		} finally {
			IOUtils.closeQuietly(reader);
		}
	}

	/**
	 * JSON/JSONL 读取路径：上层已按 compress / encoding 包装好 BufferedReader，
	 * 这里直接交给 JsonReaderImpl / JsonlReaderImpl 逐条提取，避免压缩文件读到原始字节流。
	 */
	private static void readJsonFromStream(BufferedReader reader, String context,
									Configuration readerSliceConfig, RecordSender recordSender,
									TaskPluginCollector taskPluginCollector) {
		String fileFormat = readerSliceConfig.getString(Key.FILE_FORMAT, Constant.DEFAULT_FILE_FORMAT);
		String nullFormat = readerSliceConfig.getString(Key.NULL_FORMAT);
		List<ColumnEntry> column = UnstructuredStorageReaderUtil
				.getListColumnEntry(readerSliceConfig, Key.COLUMN);
		List<JsonColumnEntry> jsonColumns = getJsonColumnEntries(readerSliceConfig);

		UnstructuredReader unstructuredReader = null;
		try {
			if (Constant.FILE_FORMAT_JSONL.equalsIgnoreCase(fileFormat)) {
				boolean extractFromJsonLines = readerSliceConfig.getBool(Key.EXTRACT_FROM_JSON_LINES, true);
				unstructuredReader = new JsonlReaderImpl(reader, jsonColumns, extractFromJsonLines);
			} else {
				unstructuredReader = new JsonReaderImpl(reader, jsonColumns);
			}
			String[] parseRows;
			while ((parseRows = unstructuredReader.readOneRecord()) != null) {
				UnstructuredStorageReaderUtil.transportOneRecord(recordSender,
						column, parseRows, nullFormat, taskPluginCollector, jsonColumns);
			}
		} catch (IOException ioe) {
			throw DataXException.asDataXException(
					UnstructuredStorageReaderErrorCode.READ_FILE_IO_ERROR,
					String.format("读取文件错误 : [%s]", context), ioe);
		} finally {
			if (unstructuredReader != null) {
				try {
					unstructuredReader.close();
				} catch (IOException e) {
					LOG.warn(String.format("关闭 reader 失败 : [%s]", e.getMessage()));
				}
			}
			IOUtils.closeQuietly(reader);
		}
	}

	/**
	 * 获取 JSON/JSONL 列配置列表：逐列反序列化并预编译 jsonPath。
	 * column 未配置（含 ["*"]）时返回 null，表示整条 JSON 作为单列原样输出。
	 */
	public static List<JsonColumnEntry> getJsonColumnEntries(Configuration configuration) {
		List<JSONObject> lists = configuration.getList(Key.COLUMN, JSONObject.class);
		if (lists == null) {
			return null;
		}
		List<JsonColumnEntry> result = new ArrayList<JsonColumnEntry>();
		for (final JSONObject object : lists) {
			JsonColumnEntry entry = JSON.parseObject(object.toJSONString(), JsonColumnEntry.class);
			entry.init();
			result.add(entry);
		}
		return result;
	}

	public static Record transportOneRecord(RecordSender recordSender,
											Configuration configuration,
											TaskPluginCollector taskPluginCollector,
											String line){
		List<ColumnEntry> column = UnstructuredStorageReaderUtil
				.getListColumnEntry(configuration, Key.COLUMN);
		// 注意: nullFormat 没有默认值
		String nullFormat = configuration.getString(Key.NULL_FORMAT);
		String delimiterInStr = configuration.getString(Key.FIELD_DELIMITER);
		validateDelimiterValue(configuration, delimiterInStr);
		if (null == delimiterInStr) {
			LOG.warn(String.format("您没有配置列分隔符, 使用默认值[%s]",
					Constant.DEFAULT_FIELD_DELIMITER));
		}

		String[] sourceLine;
		if (null != delimiterInStr && delimiterInStr.length() > 1) {
			// 多字符分隔符按完整字符串切分，保留空字段
			sourceLine = StringUtils.splitByWholeSeparatorPreserveAllTokens(line, delimiterInStr);
		} else {
			// warn: default value ',', fieldDelimiter could be \n(lineDelimiter)
			// for no fieldDelimiter
			Character fieldDelimiter = configuration.getChar(Key.FIELD_DELIMITER,
					Constant.DEFAULT_FIELD_DELIMITER);
			sourceLine = StringUtils.split(line, fieldDelimiter);
		}

		return transportOneRecord(recordSender, column, sourceLine, nullFormat, taskPluginCollector);
	}

	public static Record transportOneRecord(RecordSender recordSender,
											List<ColumnEntry> columnConfigs, String[] sourceLine,
											String nullFormat, TaskPluginCollector taskPluginCollector) {
		return transportOneRecord(recordSender, columnConfigs, sourceLine, nullFormat, taskPluginCollector, null);
	}

	/**
	 * @param jsonColumnConfigs JSON/JSONL 格式的列配置（非 JSON 格式传 null）。
	 *            非 null 时 sourceLine 已由 JsonReaderImpl 按列序提取好，
	 *            按顺序下标取值（而非 columnConfig.index），并按列应用
	 *            nullOrInvalidDataAction / defaultValue。
	 */
	public static Record transportOneRecord(RecordSender recordSender,
											List<ColumnEntry> columnConfigs, String[] sourceLine,
											String nullFormat, TaskPluginCollector taskPluginCollector,
											List<JsonColumnEntry> jsonColumnConfigs) {
		Record record = recordSender.createRecord();
		Column columnGenerated = null;

		// 创建都为String类型column的record
		if (null == columnConfigs || columnConfigs.size() == 0) {
			for (String columnValue : sourceLine) {
				// not equalsIgnoreCase, it's all ok if nullFormat is null
				if (columnValue == null || columnValue.equals(nullFormat)) {
					columnGenerated = new StringColumn(null);
				} else {
					columnGenerated = new StringColumn(columnValue);
				}
				record.addColumn(columnGenerated);
			}
			recordSender.sendToWriter(record);
		} else {
			try {
				int sequentialColumnIndex = 0;
				for (ColumnEntry columnConfig : columnConfigs) {
					String columnType = columnConfig.getType();
					Integer columnIndex = columnConfig.getIndex();
					String columnConst = columnConfig.getValue();

					String columnValue = null;

					if (jsonColumnConfigs != null) {
						// JSON/JSONL: sourceLine 已按列序提取，顺序下标取值，不使用 index
						if (sequentialColumnIndex < sourceLine.length) {
							columnValue = sourceLine[sequentialColumnIndex];
						}
						// 路径未命中、解析失败均统一返回 null; 按 nullOrInvalidDataAction 决定行为
						if (columnValue == null && sequentialColumnIndex < jsonColumnConfigs.size()) {
							JsonColumnEntry jsonEntry = jsonColumnConfigs.get(sequentialColumnIndex);
							if (!jsonEntry.isConstant()) {
								String action = jsonEntry.getNullOrInvalidDataAction();
								if ("DIRTY_DATA".equalsIgnoreCase(action)) {
									throw new IllegalArgumentException(String.format(
											"JSON 列 [%s] 缺失或为空, jsonPath: [%s]",
											jsonEntry.getName(), jsonEntry.getJsonPath()));
								} else if ("DEFAULT_VALUE".equalsIgnoreCase(action)) {
									columnValue = jsonEntry.getDefaultValue();
								}
								// AS_NULL / 未配置 / 其它 → 保持 null, 后续生成空列
							}
						}
						sequentialColumnIndex++;
					} else {
						if (null == columnIndex && null == columnConst) {
							throw DataXException
									.asDataXException(
											UnstructuredStorageReaderErrorCode.NO_INDEX_VALUE,
											"由于您配置了type, 则至少需要配置 index 或 value");
						}

						if (null != columnIndex && null != columnConst) {
							throw DataXException
									.asDataXException(
											UnstructuredStorageReaderErrorCode.MIXED_INDEX_VALUE,
											"您混合配置了index, value, 每一列同时仅能选择其中一种");
						}

						if (null != columnIndex) {
							if (columnIndex >= sourceLine.length) {
								String message = String
										.format("您尝试读取的列越界,源文件该行有 [%s] 列,您尝试读取第 [%s] 列, 数据详情[%s]",
												sourceLine.length, columnIndex + 1,
												StringUtils.join(sourceLine, ","));
								LOG.warn(message);
								throw new IndexOutOfBoundsException(message);
							}

							columnValue = sourceLine[columnIndex];
						} else {
							columnValue = columnConst;
						}
					}
					Type type = Type.valueOf(columnType.toUpperCase());
					// it's all ok if nullFormat is null
					if (columnValue == null || columnValue.equals(nullFormat)) {
						columnValue = null;
					}
					switch (type) {
						case STRING:
							columnGenerated = new StringColumn(columnValue);
							break;
						case LONG:
							try {
								columnGenerated = new LongColumn(columnValue);
							} catch (Exception e) {
								throw new IllegalArgumentException(String.format(
										"类型转换错误, 无法将[%s] 转换为[%s]", columnValue,
										"LONG"));
							}
							break;
						case DOUBLE:
							try {
								columnGenerated = new DoubleColumn(columnValue);
							} catch (Exception e) {
								throw new IllegalArgumentException(String.format(
										"类型转换错误, 无法将[%s] 转换为[%s]", columnValue,
										"DOUBLE"));
							}
							break;
						case BOOLEAN:
							try {
								columnGenerated = new BoolColumn(columnValue);
							} catch (Exception e) {
								throw new IllegalArgumentException(String.format(
										"类型转换错误, 无法将[%s] 转换为[%s]", columnValue,
										"BOOLEAN"));
							}

							break;
						case DATE:
							try {
								if (columnValue == null) {
									Date date = null;
									columnGenerated = new DateColumn(date);
								} else {
									String formatString = columnConfig.getFormat();
									//if (null != formatString) {
									if (StringUtils.isNotBlank(formatString)) {
										// 用户自己配置的格式转换, 脏数据行为出现变化
										DateFormat format = columnConfig
												.getDateFormat();
										columnGenerated = new DateColumn(
												format.parse(columnValue));
									} else {
										// 框架尝试转换
										columnGenerated = new DateColumn(
												new StringColumn(columnValue)
														.asDate());
									}
								}
							} catch (Exception e) {
								throw new IllegalArgumentException(String.format(
										"类型转换错误, 无法将[%s] 转换为[%s]", columnValue,
										"DATE"));
							}
							break;
						default:
							String errorMessage = String.format(
									"您配置的列类型暂不支持 : [%s]", columnType);
							LOG.error(errorMessage);
							throw DataXException
									.asDataXException(
											UnstructuredStorageReaderErrorCode.NOT_SUPPORT_TYPE,
											errorMessage);
					}

					record.addColumn(columnGenerated);

				}
				recordSender.sendToWriter(record);
			} catch (IllegalArgumentException iae) {
				taskPluginCollector
						.collectDirtyRecord(record, iae.getMessage());
			} catch (IndexOutOfBoundsException ioe) {
				taskPluginCollector
						.collectDirtyRecord(record, ioe.getMessage());
			} catch (Exception e) {
				if (e instanceof DataXException) {
					throw (DataXException) e;
				}
				// 每一种转换失败都是脏数据处理,包括数字格式 & 日期格式
				taskPluginCollector.collectDirtyRecord(record, e.getMessage());
			}
		}

		return record;
	}

	public static List<ColumnEntry> getListColumnEntry(
			Configuration configuration, final String path) {
		List<JSONObject> lists = configuration.getList(path, JSONObject.class);
		if (lists == null) {
			return null;
		}
		List<ColumnEntry> result = new ArrayList<ColumnEntry>();
		for (final JSONObject object : lists) {
			result.add(JSON.parseObject(object.toJSONString(),
					ColumnEntry.class));
		}
		return result;
	}

	private enum Type {
		STRING, LONG, BOOLEAN, DOUBLE, DATE, ;
	}

	/**
	 * check parameter:encoding, compress, filedDelimiter
	 * */
	public static void validateParameter(Configuration readerConfiguration) {

		// encoding check
		validateEncoding(readerConfiguration);

		//only support compress types
		validateCompress(readerConfiguration);

		//fieldDelimiter check
		validateFieldDelimiter(readerConfiguration);

		// column: 1. index type 2.value type 3.when type is Date, may have format
		validateColumn(readerConfiguration);

	}

	public static void validateEncoding(Configuration readerConfiguration) {
		// encoding check
		String encoding = readerConfiguration
				.getString(
						com.alibaba.datax.plugin.unstructuredstorage.reader.Key.ENCODING,
						com.alibaba.datax.plugin.unstructuredstorage.reader.Constant.DEFAULT_ENCODING);
		try {
			encoding = encoding.trim();
			readerConfiguration.set(Key.ENCODING, encoding);
			Charsets.toCharset(encoding);
		} catch (UnsupportedCharsetException uce) {
			throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.ILLEGAL_VALUE,
					String.format("不支持您配置的编码格式 : [%s]", encoding), uce);
		} catch (Exception e) {
			throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.CONFIG_INVALID_EXCEPTION,
					String.format("编码配置异常, 请联系我们: %s", e.getMessage()), e);
		}
	}

	public static void validateCompress(Configuration readerConfiguration) {
		String compress =readerConfiguration
				.getUnnecessaryValue(com.alibaba.datax.plugin.unstructuredstorage.reader.Key.COMPRESS,null,null);
		if(StringUtils.isNotBlank(compress)){
			compress = compress.toLowerCase().trim();
			boolean compressTag = "gzip".equals(compress) || "bzip2".equals(compress) || "zip".equals(compress)
					|| "lzo".equals(compress) || "lzo_deflate".equals(compress) || "hadoop-snappy".equals(compress)
					|| "framing-snappy".equals(compress);
			if (!compressTag) {
				throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.ILLEGAL_VALUE,
						String.format("仅支持 gzip, bzip2, zip, lzo, lzo_deflate, hadoop-snappy, framing-snappy " +
								"文件压缩格式, 不支持您配置的文件压缩格式: [%s]", compress));
			}
		}else{
			// 用户可能配置的是 compress:"",空字符串,需要将compress设置为null
			compress = null;
		}
		readerConfiguration.set(com.alibaba.datax.plugin.unstructuredstorage.reader.Key.COMPRESS, compress);

	}

	public static void validateFieldDelimiter(Configuration readerConfiguration) {
		// JSON/JSONL 按 jsonPath 提取，不需要分隔符
		String fileFormat = readerConfiguration.getString(Key.FILE_FORMAT, Constant.DEFAULT_FILE_FORMAT);
		if (Constant.FILE_FORMAT_JSON.equalsIgnoreCase(fileFormat)
				|| Constant.FILE_FORMAT_JSONL.equalsIgnoreCase(fileFormat)) {
			return;
		}
		//fieldDelimiter check
		String delimiterInStr = readerConfiguration.getString(Key.FIELD_DELIMITER, null);
		if (null == delimiterInStr) {
			throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.REQUIRED_VALUE,
					String.format("您提供配置文件有误，[%s]是必填参数.", Key.FIELD_DELIMITER));
		}
		validateDelimiterValue(readerConfiguration, delimiterInStr);
	}

	/**
	 * 校验分隔符取值本身（允许为 null，表示使用默认分隔符）：
	 * 空字符串一律报错；多字符分隔符仅在 fileFormat=text 且 useMultiCharDelimiter=true（默认）时允许，
	 * csv 只支持单字符分隔符。供各读取路径与插件 Job 校验复用。
	 */
	public static void validateDelimiterValue(Configuration readerConfiguration, String delimiterInStr) {
		if (null == delimiterInStr) {
			return;
		}
		if (delimiterInStr.isEmpty()) {
			throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.ILLEGAL_VALUE,
					String.format("[%s]不能为空字符串, 请检查您的配置.", Key.FIELD_DELIMITER));
		}
		if (delimiterInStr.length() > 1) {
			boolean useMultiCharDelimiter = readerConfiguration.getBool(Key.USE_MULTI_CHAR_DELIMITER,
					Constant.DEFAULT_USE_MULTI_CHAR_DELIMITER);
			if (!useMultiCharDelimiter) {
				// warn: 关闭多字符支持时, 长度必须为一
				throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.ILLEGAL_VALUE,
						String.format("仅仅支持单字符切分, 您配置的切分为 : [%s]", delimiterInStr));
			}
			// 多字符切分仅限 fileFormat=text；csv 仍只支持单字符分隔符
			String fileFormat = readerConfiguration.getString(Key.FILE_FORMAT, Constant.DEFAULT_FILE_FORMAT);
			if (!Constant.FILE_FORMAT_TEXT.equalsIgnoreCase(fileFormat)) {
				throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.ILLEGAL_VALUE,
						String.format("多字符分隔符仅在 fileFormat=text 时支持, 您配置的切分为 : [%s]", delimiterInStr));
			}
		}
	}

	public static void validateColumn(Configuration readerConfiguration) {
		// column: 1. index type 2.value type 3.when type is Date, may have
		// format
		List<Configuration> columns = readerConfiguration
				.getListConfiguration(com.alibaba.datax.plugin.unstructuredstorage.reader.Key.COLUMN);
		if (null == columns || columns.size() == 0) {
			throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.REQUIRED_VALUE, "您需要指定 columns");
		}
		// handle ["*"]
		if (null != columns && 1 == columns.size()) {
			String columnsInStr = columns.get(0).toString();
			if ("\"*\"".equals(columnsInStr) || "'*'".equals(columnsInStr)) {
				readerConfiguration.set(com.alibaba.datax.plugin.unstructuredstorage.reader.Key.COLUMN, null);
				columns = null;
			}
		}

		if (null != columns && columns.size() != 0) {
			String fileFormat = readerConfiguration.getString(Key.FILE_FORMAT, Constant.DEFAULT_FILE_FORMAT);
			boolean isJsonFormat = Constant.FILE_FORMAT_JSON.equalsIgnoreCase(fileFormat)
					|| Constant.FILE_FORMAT_JSONL.equalsIgnoreCase(fileFormat);
			boolean extractJsonlines = readerConfiguration.getBool(Key.EXTRACT_FROM_JSON_LINES, true);

			for (Configuration eachColumnConf : columns) {
				eachColumnConf.getNecessaryValue(com.alibaba.datax.plugin.unstructuredstorage.reader.Key.TYPE,
						UnstructuredStorageReaderErrorCode.REQUIRED_VALUE);
				Integer columnIndex = eachColumnConf
						.getInt(com.alibaba.datax.plugin.unstructuredstorage.reader.Key.INDEX);
				String columnValue = eachColumnConf
						.getString(com.alibaba.datax.plugin.unstructuredstorage.reader.Key.VALUE);

				// JSON/JSONL 格式按 jsonPath 或 value（常量列）配置
				if (isJsonFormat) {
					if (!extractJsonlines) {
						// 整行原样输出，列配置不参与提取
						continue;
					}
					String jsonPath = eachColumnConf.getString(Key.JSON_PATH);
					// jsonPath 和 value 二选一，至少需要一个
					if (StringUtils.isBlank(jsonPath) && StringUtils.isBlank(columnValue)) {
						throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.REQUIRED_VALUE,
								String.format("fileFormat 为 json/jsonl 时, 每列至少需要配置 %s 或 %s",
										Key.JSON_PATH, Key.VALUE));
					}
					continue;
				}

				if (null == columnIndex && null == columnValue) {
					throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.NO_INDEX_VALUE,
							"由于您配置了type, 则至少需要配置 index 或 value");
				}

				if (null != columnIndex && null != columnValue) {
					throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.MIXED_INDEX_VALUE,
							"您混合配置了index, value, 每一列同时仅能选择其中一种");
				}
				if (null != columnIndex && columnIndex < 0) {
					throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.ILLEGAL_VALUE,
							String.format("index需要大于等于0, 您配置的index为[%s]", columnIndex));
				}
			}
		}
	}

	public static void validateCsvReaderConfig(Configuration readerConfiguration) {
		String  csvReaderConfig = readerConfiguration.getString(Key.CSV_READER_CONFIG);
		if(StringUtils.isNotBlank(csvReaderConfig)){
			try{
				UnstructuredStorageReaderUtil.csvReaderConfigMap = JSON.parseObject(csvReaderConfig, new TypeReference<HashMap<String, Object>>() {});
			}catch (Exception e) {
				LOG.info(String.format("WARN!!!!忽略csvReaderConfig配置! 配置错误,值只能为空或者为Map结构,您配置的值为: %s", csvReaderConfig));
			}
		}
	}

	/**
	 *
	 * @Title: getRegexPathParent
	 * @Description: 获取正则表达式目录的父目录
	 * @param @param regexPath
	 * @param @return
	 * @return String
	 * @throws
	 */
	public static String getRegexPathParent(String regexPath){
		int endMark;
		for (endMark = 0; endMark < regexPath.length(); endMark++) {
			if ('*' != regexPath.charAt(endMark) && '?' != regexPath.charAt(endMark)) {
				continue;
			} else {
				break;
			}
		}
		// FTP/SFTP/HDFS 远端路径固定用 '/' 分隔，不用本地文件分隔符
		int lastDirSeparator = regexPath.substring(0, endMark).lastIndexOf(IOUtils.DIR_SEPARATOR_UNIX);
		String parentPath  = regexPath.substring(0,lastDirSeparator + 1);

		return  parentPath;
	}
	/**
	 *
	 * @Title: getRegexPathParentPath
	 * @Description: 获取含有通配符路径的父目录，目前只支持在最后一级目录使用通配符*或者?.
	 * (API jcraft.jsch.ChannelSftp.ls(String path)函数限制)  http://epaul.github.io/jsch-documentation/javadoc/
	 * @param @param regexPath
	 * @param @return
	 * @return String
	 * @throws
	 */
	public static String getRegexPathParentPath(String regexPath){
		// 调用方是 ftpreader 的 SFTP/FTP 实现，远端路径固定用 '/' 分隔
		int lastDirSeparator = regexPath.lastIndexOf(IOUtils.DIR_SEPARATOR_UNIX);
		String parentPath = "";
		parentPath = regexPath.substring(0,lastDirSeparator + 1);
		if(parentPath.contains("*") || parentPath.contains("?")){
			throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.ILLEGAL_VALUE,
					String.format("配置项目path中：[%s]不合法，目前只支持在最后一级目录使用通配符*或者?", regexPath));
		}
		return parentPath;
	}

	public static void setCsvReaderConfig(CsvReader csvReader){
		if(null != UnstructuredStorageReaderUtil.csvReaderConfigMap && !UnstructuredStorageReaderUtil.csvReaderConfigMap.isEmpty()){
			try {
				BeanUtils.populate(csvReader,UnstructuredStorageReaderUtil.csvReaderConfigMap);
				LOG.info(String.format("csvReaderConfig设置成功,设置后CsvReader:%s", JSON.toJSONString(csvReader)));
			} catch (Exception e) {
				LOG.info(String.format("WARN!!!!忽略csvReaderConfig配置!通过BeanUtils.populate配置您的csvReaderConfig发生异常,您配置的值为: %s;请检查您的配置!CsvReader使用默认值[%s]",
						JSON.toJSONString(UnstructuredStorageReaderUtil.csvReaderConfigMap),JSON.toJSONString(csvReader)));
			}
		}else {
			//默认关闭安全模式, 放开10W字节的限制
			csvReader.setSafetySwitch(false);
			LOG.info(String.format("CsvReader使用默认值[%s],csvReaderConfig值为[%s]",JSON.toJSONString(csvReader),JSON.toJSONString(UnstructuredStorageReaderUtil.csvReaderConfigMap)));
		}
	}

	public static Map<String, String> buildRecordMeta(String filePath) {
		Map<String, String> meta = new HashMap<String, String>();
		// 上下文filePath元数据注入, 目前传递的是纯文件名
		// File file = new File(filePath);
		// meta.put(Key.META_KEY_FILE_PATH, file.getName());
		meta.put(Key.META_KEY_FILE_PATH, filePath);
		return meta;
	}

	public static void setSourceFileName(Configuration configuration, List<String> sourceFiles){
		List<String> sourceFilesName = new ArrayList<String>();
		File file;
		for (String sourceFile: sourceFiles){
			file = new File(sourceFile);
			sourceFilesName.add(file.getName());
		}
		configuration.set(Constant.SOURCE_FILE_NAME, sourceFilesName);
	}

	public static void setSourceFile(Configuration configuration, List<String> sourceFiles){
		configuration.set(Constant.SOURCE_FILE, sourceFiles);
	}

	public static ArrayList<Column> getHivePartitionColumns(String filePath, List<ColumnEntry> hivePartitionColumnEntrys) {
		ArrayList<Column> hivePartitionColumns = new ArrayList<>();

		if (null == hivePartitionColumnEntrys) {
			return hivePartitionColumns;
		}

		// 对于分区列pt，则从path中找/pt=xxx/，xxx即分区列的值，另外确认在path中只有一次出现

		for (ColumnEntry columnEntry : hivePartitionColumnEntrys) {
			String parColName = columnEntry.getValue();
			String patten = String.format("/%s=", parColName);
			int index = filePath.indexOf(patten);
			if (index != filePath.lastIndexOf(patten)) {
				throw new DataXException(String.format("Found multiple partition folder in filePath %s, partition: %s", filePath, parColName));
			}

			String subPath = filePath.substring(index + 1);
			// 入参是 HDFS 上的路径（见 hdfsreader/DFSUtil 的调用点），HDFS 永远用 '/'
			// 分隔；用 File.separator 在 Windows 上会拿到 '\\'，导致切不出分区值。
			int firstSeparatorIndex = subPath.indexOf('/');
			if (firstSeparatorIndex > 0) {
				subPath = subPath.substring(0, firstSeparatorIndex);
			}

			if (subPath.split("=").length != 2) {
				throw new DataXException(String.format("Found partition column value in filePath %s failed, partition: %s", filePath, parColName));
			}
			String parColVal = subPath.split("=")[1];

			String colType = columnEntry.getType().toUpperCase();
			Type type = Type.valueOf(colType);

			Column generateColumn;
			switch (type) {
				case STRING:
					generateColumn = new StringColumn(parColVal);
					break;

				case DOUBLE:
					generateColumn = new DoubleColumn(parColVal);
					break;

				case LONG:
					generateColumn = new LongColumn(parColVal);
					break;

				case BOOLEAN:
					generateColumn = new BoolColumn(parColVal);
					break;

				case DATE:
					generateColumn = new DateColumn(new StringColumn(parColVal.toString()).asDate());
					break;

				default:
					String errorMessage = String.format("The column type you configured is not currently supported: %s", parColVal);
					LOG.error(errorMessage);
					throw DataXException.asDataXException(UnstructuredStorageReaderErrorCode.NOT_SUPPORT_TYPE, errorMessage);
			}

			hivePartitionColumns.add(generateColumn);
		}

		return hivePartitionColumns;
	}

}
