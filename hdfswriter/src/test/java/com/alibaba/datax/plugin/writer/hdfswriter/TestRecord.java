package com.alibaba.datax.plugin.writer.hdfswriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 测试用最小 Record 实现：Record 的运行时实现 DefaultRecord 在 core 模块，
 * hdfswriter 不依赖 core，这里只实现写入路径用到的接口。
 */
class TestRecord implements Record {

    private final List<Column> columns = new ArrayList<Column>();
    private Map<String, String> meta;

    @Override
    public void addColumn(Column column) {
        columns.add(column);
    }

    @Override
    public void setColumn(int i, Column column) {
        columns.set(i, column);
    }

    @Override
    public Column getColumn(int i) {
        return columns.get(i);
    }

    @Override
    public int getColumnNumber() {
        return columns.size();
    }

    @Override
    public int getByteSize() {
        int size = 0;
        for (Column column : columns) {
            size += column.getByteSize();
        }
        return size;
    }

    @Override
    public int getMemorySize() {
        return getByteSize();
    }

    @Override
    public void setMeta(Map<String, String> meta) {
        this.meta = meta;
    }

    @Override
    public Map<String, String> getMeta() {
        return meta;
    }
}