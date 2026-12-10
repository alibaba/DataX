package com.alibaba.datax.plugin.unstructuredstorage.reader.json;

import java.io.BufferedReader;
import java.io.IOException;
import java.util.List;

import com.alibaba.datax.plugin.unstructuredstorage.reader.UnstructuredReader;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * JSONL 文件 Reader
 * 每行一个 JSON，通过 JsonReaderImpl 做提取和展开。
 */
public class JsonlReaderImpl implements UnstructuredReader {

    private static final Logger logger = LoggerFactory.getLogger(JsonlReaderImpl.class);

    private final BufferedReader reader;
    private final boolean extractFromJsonLines;
    private final List<JsonColumnEntry> columnConfigs;

    /** 复用 JsonReaderImpl 的提取逻辑 */
    private final JsonReaderImpl extractor;
    /** 当前行展开后的剩余记录 */
    private String[] pending;

    public JsonlReaderImpl(BufferedReader reader, List<JsonColumnEntry> columnConfigs, boolean extractFromJsonLines) {
        this.reader = reader;
        this.extractFromJsonLines = extractFromJsonLines;
        this.columnConfigs = columnConfigs;

        this.extractor = columnConfigs != null ? new JsonReaderImpl(columnConfigs) : null;
    }

    public JsonlReaderImpl(BufferedReader reader, List<JsonColumnEntry> columnConfigs) {
        this(reader, columnConfigs, true);
    }

    public JsonlReaderImpl(BufferedReader reader) {
        this(reader, null, true);
    }

    @Override
    public String[] readOneRecord() throws IOException {
        // 上一行展开未消费完，继续返回
        if (pending != null) {
            String[] r = pending;
            pending = extractor != null ? extractor.nextExpanded() : null;
            return r;
        }

        // 不提取列：逐行原样返回（含空行）
        if (extractor == null || !extractFromJsonLines) {
            String line = reader.readLine();
            if (line == null) {
                return null;
            }
            return new String[]{line};
        }

        // 提取模式：跳过空行，逐行提取，当前行无结果时继续下一行
        while (true) {
            String line = reader.readLine();
            if (line == null) {
                return null;
            }
            if (line.trim().isEmpty()) {
                continue;
            }

            String[] record = extractor.extractRecord(line.trim());
            if (record != null) {
                pending = extractor.nextExpanded();
                return record;
            }
            // 当前行展开为空，继续下一行
        }
    }

    @Override
    public void close() throws IOException {
        logger.info("JsonlReader close");
        if (reader != null) {
            reader.close();
        }
    }
}
