package com.alibaba.datax.plugin.unstructuredstorage.writer;

import java.io.*;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import com.alibaba.datax.common.element.BytesColumn;

import com.google.common.base.Preconditions;
import org.apache.commons.codec.binary.Base64;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.compress.compressors.CompressorOutputStream;
import org.apache.commons.compress.compressors.bzip2.BZip2CompressorOutputStream;
import org.apache.commons.compress.compressors.gzip.GzipCompressorOutputStream;
import org.apache.commons.io.Charsets;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.time.FastDateFormat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.google.common.collect.Sets;

public class UnstructuredStorageWriterUtil {
    private UnstructuredStorageWriterUtil() {

    }

    private static final Logger LOG = LoggerFactory
            .getLogger(UnstructuredStorageWriterUtil.class);

    /**
     * check parameter: writeMode, encoding, compress, filedDelimiter
     * */
    public static void validateParameter(Configuration writerConfiguration) {
        // writeMode check
        String writeMode = writerConfiguration.getNecessaryValue(
                Key.WRITE_MODE,
                UnstructuredStorageWriterErrorCode.REQUIRED_VALUE);
        writeMode = writeMode.trim();
        Set<String> supportedWriteModes = Sets.newHashSet("truncate", "append",
                "nonConflict");
        if (!supportedWriteModes.contains(writeMode)) {
            throw DataXException
                    .asDataXException(
                            UnstructuredStorageWriterErrorCode.ILLEGAL_VALUE, writeMode);
        }
        writerConfiguration.set(Key.WRITE_MODE, writeMode);

        // encoding check
        String encoding = writerConfiguration.getString(Key.ENCODING);
        if (StringUtils.isBlank(encoding)) {
            // like "  ", null
            writerConfiguration.set(Key.ENCODING, Constant.DEFAULT_ENCODING);
        } else {
            try {
                encoding = encoding.trim();
                writerConfiguration.set(Key.ENCODING, encoding);
                Charsets.toCharset(encoding);
            } catch (Exception e) {
                throw DataXException.asDataXException(
                        UnstructuredStorageWriterErrorCode.ILLEGAL_VALUE, e);
            }
        }

        // only support compress types
        String compress = writerConfiguration.getString(Key.COMPRESS);
        if (StringUtils.isBlank(compress)) {
            writerConfiguration.set(Key.COMPRESS, null);
        } else {
            Set<String> supportedCompress = Sets.newHashSet("gzip", "bzip2");
            if (!supportedCompress.contains(compress.toLowerCase().trim())) {
                throw DataXException.asDataXException(
                        UnstructuredStorageWriterErrorCode.ILLEGAL_VALUE, String.format("unsupported commpress format %s ", compress));
            }
        }

        // fileFormat check
        String fileFormat = writerConfiguration.getString(Key.FILE_FORMAT);
        if (StringUtils.isBlank(fileFormat)) {
            fileFormat = Constant.FILE_FORMAT_TEXT;
            writerConfiguration.set(Key.FILE_FORMAT, fileFormat);
        }
        if (!Constant.FILE_FORMAT_CSV.equals(fileFormat)
                && !Constant.FILE_FORMAT_TEXT.equals(fileFormat)
                && !Constant.FILE_FORMAT_SQL.equals(fileFormat)
                && !Constant.FILE_FORMAT_JSONL.equals(fileFormat)) {
            throw DataXException.asDataXException(
                    UnstructuredStorageWriterErrorCode.ILLEGAL_VALUE, String.format("unsupported fileFormat  %s ", fileFormat));
        }

        // fieldDelimiter check
        String delimiterInStr = writerConfiguration.getString(Key.FIELD_DELIMITER);

        if (StringUtils.equalsIgnoreCase(fileFormat, Constant.FILE_FORMAT_CSV) &&
                null != delimiterInStr && 1 != delimiterInStr.length()) {
            throw DataXException.asDataXException(
                    UnstructuredStorageWriterErrorCode.ILLEGAL_VALUE,
                    String.format("unsupported delimiterInStr  %s ", delimiterInStr));
        }
        if (null == delimiterInStr) {
            delimiterInStr = String.valueOf(Constant.DEFAULT_FIELD_DELIMITER);
            writerConfiguration.set(Key.FIELD_DELIMITER, delimiterInStr);
        }

        // jsonl 专属校验：header 必填且不许重复；column 列级配置对齐；byteEncoding 只认 base64/hex；
        // 对 jsonl 无效的文本类参数配了给 WARN（不报错，兼容模板复用）
        if (StringUtils.equalsIgnoreCase(fileFormat, Constant.FILE_FORMAT_JSONL)) {
            validateJsonlParameter(writerConfiguration);
        }
    }

    /**
     * jsonl 格式的参数校验（从 validateParameter 拆出，仅 fileFormat=jsonl 时调用）。
     */
    private static void validateJsonlParameter(Configuration writerConfiguration) {
        List<String> headers = writerConfiguration.getList(Key.HEADER, String.class);
        if (CollectionUtils.isEmpty(headers)) {
            throw DataXException.asDataXException(
                    UnstructuredStorageWriterErrorCode.REQUIRED_VALUE,
                    String.format("header is required when fileFormat is %s", Constant.FILE_FORMAT_JSONL));
        }
        Set<String> seen = new HashSet<String>();
        for (String header : headers) {
            if (StringUtils.isBlank(header)) {
                throw DataXException.asDataXException(
                        UnstructuredStorageWriterErrorCode.ILLEGAL_VALUE,
                        "header contains blank column name when fileFormat is jsonl");
            }
            if (!seen.add(header)) {
                // JSON 对象重复 key 会静默覆盖，必须前置拦住
                throw DataXException.asDataXException(
                        UnstructuredStorageWriterErrorCode.ILLEGAL_VALUE,
                        String.format("duplicate header column name [%s] when fileFormat is jsonl", header));
            }
        }

        // column 列级配置（可选）：长度/name 与 header 对齐，dateFormat pattern 合法性
        List<Configuration> columns = writerConfiguration.getListConfiguration(Key.COLUMN);
        if (columns != null) {
            if (columns.size() != headers.size()) {
                throw DataXException.asDataXException(
                        UnstructuredStorageWriterErrorCode.ILLEGAL_VALUE,
                        String.format("column size (%d) must equal header size (%d) when fileFormat is jsonl",
                                columns.size(), headers.size()));
            }
            for (int i = 0; i < columns.size(); i++) {
                Configuration column = columns.get(i);
                String name = column.getString("name");
                if (name != null && !name.equals(headers.get(i))) {
                    throw DataXException.asDataXException(
                            UnstructuredStorageWriterErrorCode.ILLEGAL_VALUE,
                            String.format("column[%d].name [%s] does not match header[%d] [%s]",
                                    i, name, i, headers.get(i)));
                }
                String columnDateFormat = column.getString(Key.DATE_FORMAT);
                if (StringUtils.isNotBlank(columnDateFormat)) {
                    try {
                        FastDateFormat.getInstance(columnDateFormat);
                    } catch (IllegalArgumentException e) {
                        throw DataXException.asDataXException(
                                UnstructuredStorageWriterErrorCode.ILLEGAL_VALUE,
                                String.format("invalid dateFormat [%s] in column[%d]: %s",
                                        columnDateFormat, i, e.getMessage()));
                    }
                }
            }
        }

        // 插件级 dateFormat pattern 合法性（既有键，jsonl 下也生效）
        String dateFormat = writerConfiguration.getString(Key.DATE_FORMAT);
        if (StringUtils.isNotBlank(dateFormat)) {
            try {
                FastDateFormat.getInstance(dateFormat);
            } catch (IllegalArgumentException e) {
                throw DataXException.asDataXException(
                        UnstructuredStorageWriterErrorCode.ILLEGAL_VALUE,
                        String.format("invalid dateFormat [%s]: %s", dateFormat, e.getMessage()));
            }
        }

        // byteEncoding：jsonl 只认 base64（默认）/ hex，其他值报错（不按文本转，避免非法 UTF-8 丢数据）
        String byteEncoding = writerConfiguration.getString(Key.BYTE_ENCODING);
        if (StringUtils.isNotBlank(byteEncoding)
                && !Constant.BYTE_ENCODING_BASE64.equalsIgnoreCase(byteEncoding.trim())
                && !Constant.BYTE_ENCODING_HEX.equalsIgnoreCase(byteEncoding.trim())) {
            throw DataXException.asDataXException(
                    UnstructuredStorageWriterErrorCode.ILLEGAL_VALUE,
                    String.format("unsupported byteEncoding [%s] when fileFormat is jsonl, only base64/hex are supported", byteEncoding));
        }

        // 对 jsonl 无效的文本类参数：配了给 WARN，不报错
        if (writerConfiguration.getString(Key.FIELD_DELIMITER) != null) {
            LOG.warn("fieldDelimiter does not work when fileFormat is jsonl, ignored.");
        }
        if (StringUtils.isNotBlank(writerConfiguration.getString(Key.CSV_WRITER_CONFIG))) {
            LOG.warn("csvWriterConfig does not work when fileFormat is jsonl, ignored.");
        }
        if (StringUtils.isNotBlank(writerConfiguration.getString(Key.QUOTE_CHARACTER))) {
            LOG.warn("quoteChar does not work when fileFormat is jsonl, ignored.");
        }
    }

    public static List<Configuration> split(Configuration writerSliceConfig,
                                            Set<String> originAllFileExists, int mandatoryNumber) {
        LOG.info("begin do split...");
        Set<String> allFileExists = new HashSet<String>();
        allFileExists.addAll(originAllFileExists);
        List<Configuration> writerSplitConfigs = new ArrayList<Configuration>();
        String filePrefix = writerSliceConfig.getString(Key.FILE_NAME);

        String fileSuffix;
        for (int i = 0; i < mandatoryNumber; i++) {
            // handle same file name
            Configuration splitedTaskConfig = writerSliceConfig.clone();
            String fullFileName = null;
            fileSuffix = UUID.randomUUID().toString().replace('-', '_');
            fullFileName = String.format("%s__%s", filePrefix, fileSuffix);
            while (allFileExists.contains(fullFileName)) {
                fileSuffix = UUID.randomUUID().toString().replace('-', '_');
                fullFileName = String.format("%s__%s", filePrefix, fileSuffix);
            }
            allFileExists.add(fullFileName);
            splitedTaskConfig.set(Key.FILE_NAME, fullFileName);
            LOG.info(String
                    .format("splited write file name:[%s]", fullFileName));
            writerSplitConfigs.add(splitedTaskConfig);
        }
        LOG.info("end do split.");
        return writerSplitConfigs;
    }

    public static String buildFilePath(String path, String fileName,
                                       String suffix) {
        boolean isEndWithSeparator = false;
        switch (IOUtils.DIR_SEPARATOR) {
            case IOUtils.DIR_SEPARATOR_UNIX:
                isEndWithSeparator = path.endsWith(String
                        .valueOf(IOUtils.DIR_SEPARATOR));
                break;
            case IOUtils.DIR_SEPARATOR_WINDOWS:
                isEndWithSeparator = path.endsWith(String
                        .valueOf(IOUtils.DIR_SEPARATOR_WINDOWS));
                break;
            default:
                break;
        }
        if (!isEndWithSeparator) {
            path = path + IOUtils.DIR_SEPARATOR;
        }
        if (null == suffix) {
            suffix = "";
        } else {
            suffix = suffix.trim();
        }
        return String.format("%s%s%s", path, fileName, suffix);
    }

    public static void writeToStream(RecordReceiver lineReceiver,
                                     OutputStream outputStream, Configuration config, String context,
                                     TaskPluginCollector taskPluginCollector) {
        String encoding = config.getString(Key.ENCODING,
                Constant.DEFAULT_ENCODING);
        // handle blank encoding
        if (StringUtils.isBlank(encoding)) {
            encoding = Constant.DEFAULT_ENCODING;
        }
        String compress = config.getString(Key.COMPRESS);

        BufferedWriter writer = null;
        // compress logic
        try {
            if (null == compress) {
                writer = new BufferedWriter(new OutputStreamWriter(
                        outputStream, encoding));
            } else {
                // TODO more compress
                if ("gzip".equalsIgnoreCase(compress)) {
                    CompressorOutputStream compressorOutputStream = new GzipCompressorOutputStream(
                            outputStream);
                    writer = new BufferedWriter(new OutputStreamWriter(
                            compressorOutputStream, encoding));
                } else if ("bzip2".equalsIgnoreCase(compress)) {
                    CompressorOutputStream compressorOutputStream = new BZip2CompressorOutputStream(
                            outputStream);
                    writer = new BufferedWriter(new OutputStreamWriter(
                            compressorOutputStream, encoding));
                } else {
                    throw DataXException
                            .asDataXException(
                                    UnstructuredStorageWriterErrorCode.ILLEGAL_VALUE, compress);
                }
            }
            UnstructuredStorageWriterUtil.doWriteToStream(lineReceiver, writer,
                    context, config, taskPluginCollector);
        } catch (UnsupportedEncodingException uee) {
            throw DataXException
                    .asDataXException(
                            UnstructuredStorageWriterErrorCode.Write_FILE_WITH_CHARSET_ERROR, uee);
        } catch (NullPointerException e) {
            throw DataXException.asDataXException(
                    UnstructuredStorageWriterErrorCode.RUNTIME_EXCEPTION,e);
        } catch (IOException e) {
            throw DataXException.asDataXException(
                    UnstructuredStorageWriterErrorCode.Write_FILE_IO_ERROR, e);
        } finally {
            IOUtils.closeQuietly(writer);
        }
    }

    private static void doWriteToStream(RecordReceiver lineReceiver,
                                        BufferedWriter writer, String contex, Configuration config,
                                        TaskPluginCollector taskPluginCollector) throws IOException {

        String nullFormat = config.getString(Key.NULL_FORMAT);

        // 兼容format & dataFormat
        String dateFormat = config.getString(Key.DATE_FORMAT);
        DateFormat dateParse = null; // warn: 可能不兼容
        if (StringUtils.isNotBlank(dateFormat)) {
            dateParse = new SimpleDateFormat(dateFormat);
        }

        // warn: default false
        String fileFormat = config.getString(Key.FILE_FORMAT, Constant.FILE_FORMAT_TEXT);
        boolean isSqlFormat = Constant.FILE_FORMAT_SQL.equalsIgnoreCase(fileFormat);
        boolean isJsonlFormat = Constant.FILE_FORMAT_JSONL.equalsIgnoreCase(fileFormat);
        int commitSize = config.getInt(Key.COMMIT_SIZE, Constant.DEFAULT_COMMIT_SIZE);
        UnstructuredWriter unstructuredWriter = produceUnstructuredWriter(fileFormat, config, writer);

        List<String> headers = config.getList(Key.HEADER, String.class);
        if (null != headers && !headers.isEmpty() && !isSqlFormat && !isJsonlFormat) {
            unstructuredWriter.writeOneRecord(headers);
        }

        Record record = null;
        int receivedCount = 0;
        String byteEncoding = config.getString(Key.BYTE_ENCODING);
        if (isJsonlFormat) {
            // jsonl 主链路：按 Column 类型转原生 JSON 值，日期支持列级 dateFormat，null 保留为 JSON null
            JsonlTransportContext jsonlContext = buildJsonlTransportContext(config);
            while ((record = lineReceiver.getFromReader()) != null) {
                transportOneRecordJsonl(record, jsonlContext, taskPluginCollector, unstructuredWriter);
                receivedCount++;
            }
        } else {
            while ((record = lineReceiver.getFromReader()) != null) {
                UnstructuredStorageWriterUtil.transportOneRecord(record,
                        nullFormat, dateParse, taskPluginCollector,
                        unstructuredWriter, byteEncoding);
                receivedCount++;
                if (isSqlFormat && receivedCount % commitSize == 0) {
                    ((SqlWriter) unstructuredWriter).appendCommit();
                }
            }
        }

        if (isSqlFormat) {
            ((SqlWriter)unstructuredWriter).appendCommit();
        }
        // warn:由调用方控制流的关闭
        // IOUtils.closeQuietly(unstructuredWriter);
    }

    public static UnstructuredWriter produceUnstructuredWriter(String fileFormat, Configuration config, Writer writer){
        UnstructuredWriter unstructuredWriter = null;
        if (StringUtils.equalsIgnoreCase(fileFormat, Constant.FILE_FORMAT_CSV)) {

            Character fieldDelimiter = config.getChar(Key.FIELD_DELIMITER, Constant.DEFAULT_FIELD_DELIMITER);
            unstructuredWriter = TextCsvWriterManager.produceCsvWriter(writer, fieldDelimiter, config);
        } else if (StringUtils.equalsIgnoreCase(fileFormat, Constant.FILE_FORMAT_TEXT)) {

            String fieldDelimiter = config.getString(Key.FIELD_DELIMITER, String.valueOf(Constant.DEFAULT_FIELD_DELIMITER));
            unstructuredWriter = TextCsvWriterManager.produceTextWriter(writer, fieldDelimiter, config);
        } else if (StringUtils.equalsIgnoreCase(fileFormat, Constant.FILE_FORMAT_SQL)) {
            String tableName = config.getString(Key.TABLE_NAME);
            Preconditions.checkArgument(StringUtils.isNotEmpty(tableName), "table name is empty");
            String quoteChar = config.getString(Key.QUOTE_CHARACTER);
            Preconditions.checkArgument(StringUtils.isNotEmpty(quoteChar), "quote character is empty");
            String lineSeparator = config.getString(Key.LINE_DELIMITER, IOUtils.LINE_SEPARATOR);
            List<String> headers = config.getList(Key.HEADER, String.class);
            Preconditions.checkArgument(CollectionUtils.isNotEmpty(headers), "column names are empty");
            String nullFormat = config.getString(Key.NULL_FORMAT, Constant.DEFAULT_NULL_FORMAT);
            unstructuredWriter = new SqlWriter(writer, quoteChar, tableName, lineSeparator, headers, nullFormat);
        } else if (StringUtils.equalsIgnoreCase(fileFormat, Constant.FILE_FORMAT_JSONL)){
            List<String> headers = config.getList(Key.HEADER, String.class);
            if (CollectionUtils.isEmpty(headers)) {
                throw DataXException.asDataXException(
                        UnstructuredStorageWriterErrorCode.REQUIRED_VALUE,
                        String.format("header is required when fileFormat is %s", Constant.FILE_FORMAT_JSONL));
            }
            unstructuredWriter = TextCsvWriterManager.produceJsonlWriter(writer,headers, config);
        }

        return unstructuredWriter;
    }

    /**
     * jsonl 写出上下文：header、null 策略、列级/插件级 dateFormat、二进制编码。
     * 构造期一次性解析，避免每条记录重复读配置/编译日期格式。
     */
    public static final class JsonlTransportContext {
        private final List<String> headers;
        private final String nullFormat;
        private final boolean hasNullFormat;
        private final FastDateFormat[] columnDateFormats;
        private final FastDateFormat pluginDateFormat;
        private final boolean hexBytes;
        /**
         * 复用的记录 map：避免每条记录新建 LinkedHashMap（实测省 ~19% 序列化 CPU）。
         * 每个 Task 单线程顺序调用 transportOneRecordJsonl，且 writeOneJsonlRecord 内
         * JSON.toJSONString 同步完成后才返回，故复用安全；每条记录写入前 clear。
         * 非线程安全，不得跨 Task 共享（每个 Task 各自 buildJsonlTransportContext）。
         */
        private final LinkedHashMap<String, Object> reusableRecordMap;

        private JsonlTransportContext(List<String> headers, String nullFormat, boolean hasNullFormat,
                                      FastDateFormat[] columnDateFormats, FastDateFormat pluginDateFormat,
                                      boolean hexBytes) {
            this.headers = headers;
            this.nullFormat = nullFormat;
            this.hasNullFormat = hasNullFormat;
            this.columnDateFormats = columnDateFormats;
            this.pluginDateFormat = pluginDateFormat;
            this.hexBytes = hexBytes;
            this.reusableRecordMap = new LinkedHashMap<String, Object>(headers.size());
        }

        public List<String> getHeaders() {
            return headers;
        }
    }

    /**
     * 从 writer 配置构造 jsonl 写出上下文。调用前应先走 validateParameter（header 必填等校验）。
     *
     * <p>日期格式优先级：列级 column[i].dateFormat &gt; 插件级 dateFormat &gt; DataX 默认
     * （DateColumn.asString 的 ColumnCast 口径，DATETIME/DATE/TIME 三格式，可被 core.json common.column.* 覆盖）。
     * 时区与 DataX 默认口径一致（GMT+8，可被 common.column.timeZone 覆盖）。</p>
     */
    public static JsonlTransportContext buildJsonlTransportContext(Configuration config) {
        List<String> headers = config.getList(Key.HEADER, String.class);
        if (CollectionUtils.isEmpty(headers)) {
            throw DataXException.asDataXException(
                    UnstructuredStorageWriterErrorCode.REQUIRED_VALUE,
                    String.format("header is required when fileFormat is %s", Constant.FILE_FORMAT_JSONL));
        }
        // nullFormat 三态：未配置 → JSON null；"" → 空串；任意串 → 字面字符串。
        // 注意不能复用 transportOneRecord 的 nullFormat==null → "null" 字符串兜底（那是 csv/text 历史行为）。
        boolean hasNullFormat = config.get(Key.NULL_FORMAT) != null;
        String nullFormat = config.getString(Key.NULL_FORMAT);

        java.util.TimeZone timeZone = java.util.TimeZone.getTimeZone(
                config.getString("common.column.timeZone", "GMT+8"));
        FastDateFormat pluginDateFormat = null;
        String dateFormat = config.getString(Key.DATE_FORMAT);
        if (StringUtils.isNotBlank(dateFormat)) {
            pluginDateFormat = FastDateFormat.getInstance(dateFormat, timeZone);
        }
        FastDateFormat[] columnDateFormats = new FastDateFormat[headers.size()];
        List<Configuration> columns = config.getListConfiguration(Key.COLUMN);
        if (columns != null) {
            for (int i = 0; i < columns.size() && i < headers.size(); i++) {
                String columnDateFormat = columns.get(i).getString(Key.DATE_FORMAT);
                if (StringUtils.isNotBlank(columnDateFormat)) {
                    columnDateFormats[i] = FastDateFormat.getInstance(columnDateFormat, timeZone);
                }
            }
        }
        String byteEncoding = config.getString(Key.BYTE_ENCODING, Constant.BYTE_ENCODING_BASE64);
        boolean hexBytes = Constant.BYTE_ENCODING_HEX.equalsIgnoreCase(StringUtils.trimToEmpty(byteEncoding));
        return new JsonlTransportContext(headers, nullFormat, hasNullFormat, columnDateFormats, pluginDateFormat, hexBytes);
    }

    /**
     * jsonl 专用记录转换：按 Column 类型转原生 JSON 值（number/boolean/string），
     * DATE 预格式化成字符串（列级 dateFormat 优先），BYTES 按 base64/hex，
     * null 列按三态处理。转换异常抛 IllegalArgumentException 走脏数据链路。
     *
     * <p>与 {@link #transportOneRecord} 的区别：后者入口即 List&lt;String&gt;，类型信息已丢，
     * 且 null 兜底为字面 "null" 字符串；jsonl 需要原生类型与 JSON null，故独立一条链路。
     * csv/text/sql 路径不受影响。</p>
     */
    public static void transportOneRecordJsonl(Record record, JsonlTransportContext context,
                                               TaskPluginCollector taskPluginCollector,
                                               UnstructuredWriter unstructuredWriter) {
        try {
            int recordLength = record.getColumnNumber();
            if (recordLength != context.headers.size()) {
                throw new IllegalArgumentException(String.format(
                        "The number of columns in the record (%d) does not match the number of header (%d).",
                        recordLength, context.headers.size()));
            }
            Map<String, Object> recordMap = context.reusableRecordMap;
            recordMap.clear();
            for (int i = 0; i < recordLength; i++) {
                Column column = record.getColumn(i);
                Object value;
                if (column == null || column.getRawData() == null) {
                    // null 三态：未配置 nullFormat → JSON null；配了 → 字面字符串（含空串）
                    value = context.hasNullFormat ? context.nullFormat : null;
                } else {
                    value = columnToJsonlValue(column, context, i);
                }
                recordMap.put(context.headers.get(i), value);
            }
            if (unstructuredWriter instanceof JsonlWriterImpl) {
                ((JsonlWriterImpl) unstructuredWriter).writeOneJsonlRecord(recordMap);
            } else {
                // 理论上不会走到：produceUnstructuredWriter(jsonl) 必产 JsonlWriterImpl
                throw new IllegalArgumentException("jsonl record requires JsonlWriterImpl, got "
                        + unstructuredWriter.getClass().getName());
            }
        } catch (IllegalArgumentException e) {
            taskPluginCollector.collectDirtyRecord(record, e);
        } catch (DataXException e) {
            taskPluginCollector.collectDirtyRecord(record, e);
        } catch (Exception e) {
            throw DataXException.asDataXException(
                    UnstructuredStorageWriterErrorCode.Write_ERROR, e.getMessage(), e);
        }
    }

    /**
     * 单列 Column → 原生 JSON 值。类型映射：
     * LONG/INT → BigInteger（不用 asLong：超 long 范围会抛 OverFlow，BigInteger 序列化仍是无损 JSON number）；
     * DOUBLE → BigDecimal（保精度保 scale）；BOOL → Boolean；DATE → 预格式化字符串；
     * BYTES → base64/hex 字符串；其他（STRING/BAD）→ asString。
     */
    private static Object columnToJsonlValue(Column column, JsonlTransportContext context, int columnIndex) {
        switch (column.getType()) {
            case LONG:
            case INT:
                return column.asBigInteger();
            case DOUBLE:
                return column.asBigDecimal();
            case BOOL:
                return column.asBoolean();
            case DATE:
                FastDateFormat format = context.columnDateFormats[columnIndex];
                if (format == null) {
                    format = context.pluginDateFormat;
                }
                if (format != null) {
                    return format.format(column.asDate());
                }
                // DataX 默认：ColumnCast 按 DATETIME/DATE/TIME 子类型格式化
                return column.asString();
            case BYTES:
                byte[] bytes = column.asBytes();
                return context.hexBytes ? Hex.encodeHexString(bytes) : Base64.encodeBase64String(bytes);
            default:
                return column.asString();
        }
    }

    /**
     * 异常表示脏数据
     * */
    public static void transportOneRecord(Record record, String nullFormat,
                                          DateFormat dateParse, TaskPluginCollector taskPluginCollector,
                                          UnstructuredWriter unstructuredWriter, String byteEncoding) {
        // warn: default is null
        if (null == nullFormat) {
            nullFormat = "null";
        }
        try {
            List<String> splitedRows = new ArrayList<String>();
            int recordLength = record.getColumnNumber();
            if (0 != recordLength) {
                Column column;
                for (int i = 0; i < recordLength; i++) {
                    column = record.getColumn(i);
                    if (null != column.getRawData()) {
                        boolean isDateColumn = column instanceof DateColumn;
                        if (!isDateColumn) {
                            if (column instanceof BytesColumn) {
                                if ("base64".equalsIgnoreCase(byteEncoding)) {
                                    splitedRows.add(Base64.encodeBase64String(column.asBytes()));
                                } else {
                                    splitedRows.add(column.asString());
                                }
                            } else {
                                splitedRows.add(column.asString());
                            }
                        } else {
                            if (null != dateParse) {
                                splitedRows.add(dateParse.format(column
                                        .asDate()));
                            } else {
                                splitedRows.add(column.asString());
                            }
                        }
                    } else {
                        // warn: it's all ok if nullFormat is null
                        splitedRows.add(nullFormat);
                    }
                }
            }
            unstructuredWriter.writeOneRecord(splitedRows);
        } catch (IllegalArgumentException e){
            // warn: dirty data
            taskPluginCollector.collectDirtyRecord(record, e);
        } catch (DataXException e){
            // warn: dirty data
            taskPluginCollector.collectDirtyRecord(record, e);
        } catch (Exception e) {
            // throw exception, it is not dirty data,
            // may be network unreachable and the other problem
            throw DataXException.asDataXException(
                    UnstructuredStorageWriterErrorCode.Write_ERROR, e.getMessage(),e);
        }
    }

}
