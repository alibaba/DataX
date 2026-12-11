package com.alibaba.datax.plugin.unstructuredstorage.writer;

import java.io.IOException;
import java.io.Writer;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONWriter;
import com.alibaba.fastjson2.TypeReference;
import org.apache.commons.beanutils.BeanUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.csvreader.CsvWriter;


public class TextCsvWriterManager {

    public static UnstructuredWriter produceTextWriter( Writer writer, String fieldDelimiter, Configuration config) {
        return new TextWriterImpl(writer, fieldDelimiter, config);
    }

    public static UnstructuredWriter produceCsvWriter( Writer writer, char fieldDelimiter, Configuration config) {
        return new CsvWriterImpl(writer, fieldDelimiter, config);
    }

    public static UnstructuredWriter produceJsonlWriter( Writer writer,  List<String> columnNames, Configuration config) {
        return new JsonlWriterImpl(writer, columnNames, config);
    }
}

class CsvWriterImpl implements UnstructuredWriter {
    private static final Logger LOG = LoggerFactory
            .getLogger(CsvWriterImpl.class);
    // csv 严格符合csv语法, 有标准的转义等处理
    private char fieldDelimiter;
    private String lineDelimiter;
    private DataXCsvWriter csvWriter;

    public CsvWriterImpl(Writer writer, char fieldDelimiter, Configuration config) {
        this.fieldDelimiter = fieldDelimiter;
        this.lineDelimiter = config.getString(Key.LINE_DELIMITER, IOUtils.LINE_SEPARATOR);
        this.csvWriter = new DataXCsvWriter(writer, this.fieldDelimiter);
        this.csvWriter.setTextQualifier('"');
        this.csvWriter.setUseTextQualifier(true);
        // warn: in linux is \n , in windows is \r\n
        this.csvWriter.setRecordDelimiter(this.lineDelimiter.charAt(0));

        String csvWriterConfig = config.getString(Key.CSV_WRITER_CONFIG);
        if (StringUtils.isNotBlank(csvWriterConfig)) {
            try {
                HashMap<String, Object> csvWriterConfigMap = JSON.parseObject(csvWriterConfig,
                        new TypeReference<HashMap<String, Object>>() {
                        });
                if (!csvWriterConfigMap.isEmpty()) {
                    // this.csvWriter.setComment(var1);
                    // this.csvWriter.setDelimiter(var1);
                    // this.csvWriter.setEscapeMode(var1);
                    // this.csvWriter.setForceQualifier(var1);
                    // this.csvWriter.setRecordDelimiter(var1);
                    // this.csvWriter.setTextQualifier(var1);
                    // this.csvWriter.setUseTextQualifier(var1);
                    BeanUtils.populate(this.csvWriter, csvWriterConfigMap);
                    LOG.info(String.format("csvwriterConfig is set successfully. After setting, csvwriter:%s", JSON.toJSONString(this.csvWriter)));
                }
            } catch (Exception e) {
                LOG.warn(String.format("invalid csvWriterConfig config: %s, DataX will ignore it.", csvWriterConfig),
                        e);
            }
        }
    }

    @Override
    public void writeOneRecord(List<String> splitedRows) throws IOException {
        if (splitedRows.isEmpty()) {
            LOG.info("Found one record line which is empty.");
        }
        this.csvWriter.writeRecord(splitedRows.toArray(new String[0]));
    }

    @Override
    public void flush() throws IOException {
        this.csvWriter.flush();
    }

    @Override
    public void close() throws IOException {
        this.csvWriter.close();
    }

}

class TextWriterImpl implements UnstructuredWriter {
    private static final Logger LOG = LoggerFactory
            .getLogger(TextWriterImpl.class);
    // text StringUtils的join方式, 简单的字符串拼接
    private String fieldDelimiter;
    private Writer textWriter;
    private String lineDelimiter;

    public TextWriterImpl(Writer writer, String fieldDelimiter, Configuration config) {
        this.fieldDelimiter = fieldDelimiter;
        this.textWriter = writer;
        this.lineDelimiter = config.getString(Key.LINE_DELIMITER, IOUtils.LINE_SEPARATOR);
    }

    @Override
    public void writeOneRecord(List<String> splitedRows) throws IOException {
        if (splitedRows.isEmpty()) {
            LOG.info("Found one record line which is empty.");
        }
        this.textWriter.write(String.format("%s%s",
                StringUtils.join(splitedRows, this.fieldDelimiter),
                this.lineDelimiter));
    }

    @Override
    public void flush() throws IOException {
        this.textWriter.flush();
    }

    @Override
    public void close() throws IOException {
        this.textWriter.close();
    }

}


/**
 * JSONL（JSON Lines）写出：一行一个独立 JSON 对象，key 为 header 列名，按 header 顺序保序。
 *
 * <p>值由 {@link UnstructuredStorageWriterUtil#transportOneRecordJsonl} 按 Column 类型
 * 转成原生 JSON 值（number/boolean/string）后交给 {@link #writeOneJsonlRecord(Map)}；
 * null 列默认写出 JSON null（WriteNulls），可用 writeNullKey=false 改为不写该 key。</p>
 *
 * <p>fastjson2 Feature 取舍：WriteNulls 常开（schema 稳定）；LargeObject 常开（大值优化，
 * 小记录无回退）；EscapeNoneAscii 可配（唯一能转义 \u2028/\u2029 的选项，代价是中文变转义）；
 * ReferenceDetection 保持默认关（每行独立 map + 独立序列化，不可能出现 $ref）；
 * PrettyFormat 等会破坏「一行一 JSON」的 Feature 一律不开。</p>
 */
class JsonlWriterImpl implements UnstructuredWriter {
    private static final Logger LOG = LoggerFactory
            .getLogger(JsonlWriterImpl.class);

    private final Writer jsonlWriter;
    private final List<String> columnNames;
    private final String lineDelimiter;
    private final boolean writeNullKey;
    private final JSONWriter.Feature[] features;
    /** writeNullKey=false 时复用的过滤 map（避免每条记录新建）；单线程顺序调用，序列化同步完成后才返回，复用安全。 */
    private final LinkedHashMap<String, Object> sparseFilterMap;

    public JsonlWriterImpl(Writer writer, List<String> columnNames, Configuration config) {
        this.jsonlWriter = writer;
        this.columnNames = columnNames;
        this.lineDelimiter = config.getString(Key.LINE_DELIMITER, Constant.DEFAULT_JSONL_LINE_DELIMITER);
        this.writeNullKey = config.getBool(Key.WRITE_NULL_KEY, true);
        boolean escapeNoneAscii = config.getBool(Key.ESCAPE_NONE_ASCII, false);
        this.features = escapeNoneAscii
                ? new JSONWriter.Feature[]{JSONWriter.Feature.WriteNulls, JSONWriter.Feature.LargeObject, JSONWriter.Feature.EscapeNoneAscii}
                : new JSONWriter.Feature[]{JSONWriter.Feature.WriteNulls, JSONWriter.Feature.LargeObject};
        this.sparseFilterMap = this.writeNullKey ? null : new LinkedHashMap<String, Object>(columnNames.size());
    }

    /**
     * csv/text 兼容入口：把字符串列表按 header 拼成 JSON 对象。
     * jsonl 主链路走 {@link #writeOneJsonlRecord(Map)}（类型化值）。
     */
    @Override
    public void writeOneRecord(List<String> splitedRows) throws IOException {
        if (splitedRows.size() != this.columnNames.size()) {
            // IllegalArgumentException 走脏数据链路，不中断整个任务
            throw new IllegalArgumentException(String.format(
                    "The number of columns in the record (%d) does not match the expected number of columns (%d).",
                    splitedRows.size(), this.columnNames.size()));
        }
        Map<String, Object> recordMap = new LinkedHashMap<String, Object>(splitedRows.size());
        for (int i = 0; i < splitedRows.size(); i++) {
            recordMap.put(this.columnNames.get(i), splitedRows.get(i));
        }
        writeOneJsonlRecord(recordMap);
    }

    /**
     * 写出一行 JSONL。map 的 key 顺序即输出顺序（调用方用 LinkedHashMap 保序）；
     * value 为 null 时按 writeNullKey 决定写 JSON null 还是不写该 key；
     * 空 map 写出 {}。
     */
    public void writeOneJsonlRecord(Map<String, Object> recordMap) throws IOException {
        if (recordMap.isEmpty()) {
            this.jsonlWriter.write("{}" + this.lineDelimiter);
            return;
        }
        Map<String, Object> toWrite = recordMap;
        if (!this.writeNullKey) {
            toWrite = this.sparseFilterMap;
            toWrite.clear();
            for (Map.Entry<String, Object> entry : recordMap.entrySet()) {
                if (entry.getValue() != null) {
                    toWrite.put(entry.getKey(), entry.getValue());
                }
            }
        }
        String jsonRecord = JSON.toJSONString(toWrite, this.features);
        this.jsonlWriter.write(jsonRecord + this.lineDelimiter);
    }

    @Override
    public void flush() throws IOException {
        this.jsonlWriter.flush();
    }

    @Override
    public void close() throws IOException {
        this.jsonlWriter.close();
    }

}