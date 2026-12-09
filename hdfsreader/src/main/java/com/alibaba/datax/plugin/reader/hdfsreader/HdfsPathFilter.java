package com.alibaba.datax.plugin.reader.hdfsreader;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PathFilter;

/**
 * Created by wmy on 16/11/29.
 */
public class HdfsPathFilter implements PathFilter {

    private String regex = null;

    public HdfsPathFilter(String regex) {
        this.regex = regex;
    }

    @Override
    public boolean accept(Path path) {
        return regex != null ? path.getName().matches(regex) : true;
    }

    /**
     * Hadoop 约定：以 _ 或 . 开头的文件是隐藏文件（如 _SUCCESS、Hive ACID 的
     * _orc_acid_version、.crc 校验文件），它们不是数据文件，读取时应跳过。
     */
    public static boolean isHiddenFile(Path path) {
        String name = path.getName();
        return name.startsWith("_") || name.startsWith(".");
    }
}
