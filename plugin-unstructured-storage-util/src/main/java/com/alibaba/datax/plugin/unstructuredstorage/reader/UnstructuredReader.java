package com.alibaba.datax.plugin.unstructuredstorage.reader;

import java.io.IOException;

/**
 * 非结构化存储逐条读取接口：readOneRecord 返回一条已按列提取好的字符串数组，
 * 读完返回 null。JSON/JSONL 等无法按分隔符切分的格式通过该接口逐条产出记录。
 */
public interface UnstructuredReader {

    /**
     * 读取下一条记录，无更多记录时返回 null。
     */
    String[] readOneRecord() throws IOException;

    /**
     * 关闭底层输入。
     */
    void close() throws IOException;
}