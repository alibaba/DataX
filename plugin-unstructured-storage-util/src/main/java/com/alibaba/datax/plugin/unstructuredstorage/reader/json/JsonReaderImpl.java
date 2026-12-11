package com.alibaba.datax.plugin.unstructuredstorage.reader.json;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;

import com.alibaba.datax.plugin.unstructuredstorage.reader.UnstructuredReader;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONPath;

/**
 * JSON 文件 Reader
 * JSONPath 在构造时预编译到 JsonColumnEntry 中，
 * 运行时逐列 extract(jsonStr) 直接从 String 提取（避免中间 JSON 对象创建）。
 * $[*] 展开在内部完成，readOneRecord / extractRecord 逐条返回。
 *
 * 同前缀（共享同一 [*]）的多列按父数组下标 ZIP 对齐，缺失字段为 null；
 * 不同前缀的 [*] 列在轴间做笛卡尔积；非数组列在每行 broadcast。
 */
public class JsonReaderImpl implements UnstructuredReader {

    private final BufferedReader bufferedReader;
    private final List<JsonColumnEntry> columnConfigs;
    private final boolean needsExpand;

    private boolean hasRead = false;
    private Queue<String[]> expandedQueue;

    // ── 文件读取构造 ──

    /**
     * 推荐入口。上层（UnstructuredStorageReaderUtil）已经按 compress / charset 包装好 BufferedReader，
     * 这里直接复用，避免 JSON 分支再走一次原始 InputStream 导致 gzip 等压缩文件读不出来。
     */
    public JsonReaderImpl(BufferedReader bufferedReader, List<JsonColumnEntry> columnConfigs) {
        this.bufferedReader = bufferedReader;
        this.columnConfigs = columnConfigs;
        this.needsExpand = initColumns(columnConfigs);
    }

    public JsonReaderImpl(InputStream inputStream, List<JsonColumnEntry> columnConfigs) {
        // 无压缩/编码上下文的调用方；统一以 UTF-8 包装，避免依赖平台默认 charset。
        this(new BufferedReader(new InputStreamReader(inputStream, StandardCharsets.UTF_8)), columnConfigs);
    }

    // ── 字符串提取构造（供 JsonlReaderImpl 复用） ──

    /**
     * 仅用于字符串提取的轻量构造，无 reader。
     * JsonlReaderImpl 持有一个实例，逐行调用 {@link #extractRecord(String)}。
     */
    JsonReaderImpl(List<JsonColumnEntry> columnConfigs) {
        this.bufferedReader = null;
        this.columnConfigs = columnConfigs;
        this.needsExpand = initColumns(columnConfigs);
        this.hasRead = true; // 字符串模式不读文件
    }

    private static boolean initColumns(List<JsonColumnEntry> columnConfigs) {
        boolean hasWildcard = false;
        if (columnConfigs != null) {
            for (JsonColumnEntry entry : columnConfigs) {
                entry.init();
                if (entry.isArrayData()) {
                    hasWildcard = true;
                }
            }
        }
        return hasWildcard;
    }

    // ── JSON 文件读取 ──

    @Override
    public String[] readOneRecord() throws IOException {
        if (expandedQueue != null) {
            return expandedQueue.poll();
        }

        if (hasRead) {
            return null;
        }
        hasRead = true;

        String jsonStr = readFile();
        if (jsonStr == null) {
            return null;
        }

        return extractRecord(jsonStr);
    }

    // ── JSONL 字符串提取（JsonlReaderImpl 逐行调用） ──

    /**
     * 从 JSON 字符串提取一条记录（含 $[*] 展开后的第一条）。
     * 后续展开行通过 {@link #nextExpanded()} 获取。
     */
    String[] extractRecord(String jsonStr) {
        if (jsonStr == null || jsonStr.isEmpty() || isBlankArray(jsonStr)) {
            return null;
        }

        // 无列配置，返回原始 JSON
        if (columnConfigs == null || columnConfigs.isEmpty()) {
            return new String[]{jsonStr};
        }

        int n = columnConfigs.size();

        // 无 [*] 列：直接逐列提取，单条返回
        if (!needsExpand) {
            String[] sourceLine = new String[n];
            for (int i = 0; i < n; i++) {
                JsonColumnEntry col = columnConfigs.get(i);
                if (col.isConstant()) {
                    sourceLine[i] = col.getValue();
                } else {
                    sourceLine[i] = extractColumnValue(jsonStr, col);
                }
            }
            return sourceLine;
        }

        // 含 [*] 列：按 [*] 前缀分组，同前缀组 ZIP 对齐，跨组笛卡尔积
        // 1) 按前缀分组（仅含非空 subPath 的列才能进入“多列同步”分组；裸 [*] 走单列轴）
        Map<String, List<Integer>> groupByPrefix = new LinkedHashMap<>();
        for (int i = 0; i < n; i++) {
            JsonColumnEntry col = columnConfigs.get(i);
            if (col.isArrayData() && col.getCompiledSubPath() != null) {
                String prefix = col.getArrayPrefix();
                List<Integer> bucket = groupByPrefix.get(prefix);
                if (bucket == null) {
                    bucket = new ArrayList<>();
                    groupByPrefix.put(prefix, bucket);
                }
                bucket.add(i);
            }
        }

        String[] scalars = new String[n];
        List<JsonRecordExpander.ExpandAxis> axes = new ArrayList<>();
        Set<Integer> handledByGroup = new HashSet<>();

        // 2) 对 size>=2 的前缀组：解析 jsonStr，按前缀提取父数组并对齐
        Object parsed = null;
        for (Map.Entry<String, List<Integer>> e : groupByPrefix.entrySet()) {
            List<Integer> cols = e.getValue();
            if (cols.size() < 2) {
                continue;
            }
            if (parsed == null) {
                parsed = JSON.parse(jsonStr);
            }
            JsonColumnEntry firstCol = columnConfigs.get(cols.get(0));
            Object parentResult;
            try {
                parentResult = firstCol.getCompiledPrefixPath().eval(parsed);
            } catch (Exception ex) {
                throw new RuntimeException(
                        "Failed to extract parent path " + firstCol.getArrayPrefix()
                                + ", error: " + ex.getMessage(), ex);
            }

            List<?> parentList;
            if (parentResult == null) {
                parentList = Collections.emptyList();
            } else if (parentResult instanceof List) {
                parentList = (List<?>) parentResult;
            } else {
                parentList = Collections.singletonList(parentResult);
            }

            int[] colIndexes = new int[cols.size()];
            for (int j = 0; j < cols.size(); j++) {
                colIndexes[j] = cols.get(j);
            }
            List<String[]> rows = new ArrayList<>(parentList.size());
            for (Object element : parentList) {
                String[] row = new String[colIndexes.length];
                for (int j = 0; j < colIndexes.length; j++) {
                    JsonColumnEntry col = columnConfigs.get(colIndexes[j]);
                    JSONPath sub = col.getCompiledSubPath();
                    Object val;
                    if (element == null) {
                        val = null;
                    } else {
                        try {
                            val = sub.eval(element);
                        } catch (Exception ex) {
                            val = null;
                        }
                    }
                    row[j] = val == null ? null : val.toString();
                }
                rows.add(row);
            }
            axes.add(new JsonRecordExpander.ExpandAxis(colIndexes, rows));
            for (int idx : colIndexes) {
                handledByGroup.add(idx);
            }
        }

        // 3) 处理剩余列（标量、常量、单列 [*]、退化裸 [*]）
        for (int i = 0; i < n; i++) {
            if (handledByGroup.contains(i)) {
                continue;
            }
            JsonColumnEntry col = columnConfigs.get(i);
            if (col.isConstant()) {
                scalars[i] = col.getValue();
                continue;
            }
            if (col.isArrayData()) {
                // 单列 [*]（独占前缀，或裸 [*]）→ 单列轴
                String encoded = extractColumnValue(jsonStr, col);
                List<String[]> rows = new ArrayList<>();
                if (encoded != null) {
                    try {
                        JSONArray arr = JSON.parseArray(encoded);
                        if (arr != null) {
                            for (int k = 0; k < arr.size(); k++) {
                                Object v = arr.get(k);
                                rows.add(new String[]{v == null ? null : v.toString()});
                            }
                        }
                    } catch (Exception ex) {
                        // 不是数组，按标量处理
                        scalars[i] = encoded;
                        continue;
                    }
                }
                axes.add(new JsonRecordExpander.ExpandAxis(new int[]{i}, rows));
            } else {
                scalars[i] = extractColumnValue(jsonStr, col);
            }
        }

        List<String[]> records = JsonRecordExpander.expandGrouped(n, scalars, axes);
        if (records.isEmpty()) {
            return null;
        }
        expandedQueue = new ArrayDeque<>(records);
        return expandedQueue.poll();
    }

    /**
     * 返回 extractRecord 产生的下一条展开记录，无更多时返回 null。
     */
    String[] nextExpanded() {
        if (expandedQueue != null) {
            return expandedQueue.poll();
        }
        return null;
    }

    // ── 内部方法 ──

    private String readFile() throws IOException {
        StringBuilder sb = new StringBuilder();
        try (BufferedReader reader = this.bufferedReader) {
            String line;
            while ((line = reader.readLine()) != null) {
                sb.append(line);
            }
        }
        String s = sb.toString().trim();
        return s.isEmpty() ? null : s;
    }

    /**
     * 使用预编译 JSONPath 直接从 String 提取单列值。
     * 直接从字符串提取，性能优于先 parse 再 eval。
     */
    private static String extractColumnValue(String jsonStr, JsonColumnEntry col) {
        JSONPath compiledPath = col.getCompiledPath();
        try {
            Object result = compiledPath.extract(jsonStr);
            if (result == null) {
                return null;
            }
            if (col.isArrayData()) {
                return JSON.toJSONString(result);
            }
            return result.toString();
        } catch (Exception e) {
            // 统一语义:路径未命中与解析失败均按"取不到值"处理,返回 null。
            // 由 transportOneRecord 根据 nullOrInvalidDataAction 决定后续行为(AS_NULL/DEFAULT_VALUE/DIRTY_DATA)。
            return null;
        }
    }

    private static boolean isBlankArray(String s) {
        int len = s.length();
        if (len < 2 || s.charAt(0) != '[' || s.charAt(len - 1) != ']') {
            return false;
        }
        for (int i = 1; i < len - 1; i++) {
            if (!Character.isWhitespace(s.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void close() throws IOException {
        if (bufferedReader != null) {
            bufferedReader.close();
        }
    }
}
