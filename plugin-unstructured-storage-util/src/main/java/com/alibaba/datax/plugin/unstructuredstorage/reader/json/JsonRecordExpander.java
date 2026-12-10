package com.alibaba.datax.plugin.unstructuredstorage.reader.json;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * JSON 记录展开器
 *
 * 展开语义：
 * - 共享同一 [*] 前缀的多列：按父数组下标 ZIP 对齐（缺失字段为 null）。
 * - 不同 [*] 前缀的多列、单列 [*] 列、退化的“裸 [*]”列：在轴间做笛卡尔积。
 * - 非数组列：在每行重复（broadcast）。
 *
 * 核心入口为 {@link #expandGrouped(int, String[], List)}：调用方（{@link JsonReaderImpl}）
 * 负责按 [*] 前缀预先分组并对齐元素，从而保留父数组长度（fastjson2 的 $[*].x 在
 * 缺失字段时会折叠数组长度，因此不能仅依赖单列扁平结果做 zip）。
 *
 * 兼容入口 {@link #expand(String[], List)} 接收旧式的“每列一个 JSON 字符串”输入，
 * 将每个数组列按各自轴展开（仅供单列和不同前缀场景使用，无法解决缺失字段对齐）。
 */
public class JsonRecordExpander {

    /**
     * 展开轴：一组同步前进的列（zip 对齐）。
     * 单列轴: columnIndexes.length == 1，每行只填该列。
     * 多列轴(同前缀组): columnIndexes.length >= 2，rows 中每行长度等于 columnIndexes.length。
     */
    public static class ExpandAxis {
        /** 轴覆盖的输出列下标 */
        public final int[] columnIndexes;
        /** 每行的值，row[j] 对应 columnIndexes[j] */
        public final List<String[]> rows;

        public ExpandAxis(int[] columnIndexes, List<String[]> rows) {
            this.columnIndexes = columnIndexes;
            this.rows = rows == null ? Collections.<String[]>emptyList() : rows;
        }
    }

    /**
     * 检查是否需要展开
     */
    public static boolean needsExpand(List<JsonColumnEntry> columnConfigs) {
        if (columnConfigs == null || columnConfigs.isEmpty()) {
            return false;
        }
        for (JsonColumnEntry entry : columnConfigs) {
            if (entry.isArrayData()) {
                return true;
            }
        }
        return false;
    }

    /**
     * 分组展开：轴间做笛卡尔积，轴内 zip 对齐，标量列在每行 broadcast。
     *
     * @param totalColumns  输出列总数（=== columnConfigs.size()）
     * @param scalarValues  标量列的值；下标对应输出列；非标量位置的值会被轴覆盖（一般传 null）
     * @param axes          展开轴列表（可能为空）
     */
    public static List<String[]> expandGrouped(int totalColumns, String[] scalarValues, List<ExpandAxis> axes) {
        List<String[]> result = new ArrayList<>();
        if (totalColumns <= 0) {
            return result;
        }
        if (axes == null) {
            axes = Collections.emptyList();
        }

        // 计算每个轴的有效大小：空轴当作 1 行 null
        int[] axisSize = new int[axes.size()];
        long totalRows = 1L;
        for (int i = 0; i < axes.size(); i++) {
            int s = axes.get(i).rows.size();
            if (s == 0) {
                s = 1;
            }
            axisSize[i] = s;
            totalRows *= s;
        }

        for (long row = 0; row < totalRows; row++) {
            String[] record = new String[totalColumns];
            // 先填标量
            if (scalarValues != null) {
                for (int c = 0; c < totalColumns; c++) {
                    record[c] = scalarValues[c];
                }
            }
            // 再填轴：从最后一根轴开始按混合进制取下标
            long divisor = 1L;
            for (int a = axes.size() - 1; a >= 0; a--) {
                ExpandAxis axis = axes.get(a);
                int sz = axisSize[a];
                int idx = (int) ((row / divisor) % sz);
                divisor *= sz;
                String[] axisRow = axis.rows.isEmpty() ? null : axis.rows.get(idx);
                for (int j = 0; j < axis.columnIndexes.length; j++) {
                    record[axis.columnIndexes[j]] = axisRow == null ? null : axisRow[j];
                }
            }
            result.add(record);
        }
        return result;
    }

    /**
     * 兼容入口：每列一个 JSON 字符串（数组列已被编码为 JSON 数组字符串）。
     * 每个数组列单独成一根单列轴；非数组列作为标量。
     *
     * 注意：本入口无法解决“同前缀组缺失字段对齐”问题，仅供旧测试和调用方做基本展开。
     * 生产路径请使用 {@link JsonReaderImpl#extractRecord(String)} 内的分组逻辑。
     */
    public static List<String[]> expand(String[] sourceLine, List<JsonColumnEntry> columnConfigs) {
        if (sourceLine == null || sourceLine.length == 0) {
            return new ArrayList<>();
        }
        int n = sourceLine.length;
        String[] scalars = new String[n];
        List<ExpandAxis> axes = new ArrayList<>();

        for (int i = 0; i < n; i++) {
            JsonColumnEntry col = columnConfigs.get(i);
            if (col.isArrayData() && sourceLine[i] != null) {
                List<String[]> rows = new ArrayList<>();
                try {
                    JSONArray arr = JSON.parseArray(sourceLine[i]);
                    if (arr != null) {
                        for (int j = 0; j < arr.size(); j++) {
                            Object val = arr.get(j);
                            rows.add(new String[]{val == null ? null : val.toString()});
                        }
                    }
                    axes.add(new ExpandAxis(new int[]{i}, rows));
                } catch (Exception e) {
                    // 不可解析为数组，按标量处理
                    scalars[i] = sourceLine[i];
                }
            } else {
                scalars[i] = sourceLine[i];
            }
        }
        return expandGrouped(n, scalars, axes);
    }
}
