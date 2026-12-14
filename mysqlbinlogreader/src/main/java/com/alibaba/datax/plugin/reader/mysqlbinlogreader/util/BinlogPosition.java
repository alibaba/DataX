package com.alibaba.datax.plugin.reader.mysqlbinlogreader.util;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * binlog 位点四元组：file / position / gtidSet / timestampMillis。
 * 用于起点解析、终点判定、心跳与 collectMessage 上报（调度串接口径）。
 * 不可变。
 */
public final class BinlogPosition {

    private final String binlogFile;
    private final long binlogPosition;
    private final String gtidSet;
    private final long timestampMillis;

    public BinlogPosition(String binlogFile, long binlogPosition, String gtidSet, long timestampMillis) {
        this.binlogFile = binlogFile;
        this.binlogPosition = binlogPosition;
        this.gtidSet = gtidSet == null ? "" : gtidSet;
        this.timestampMillis = timestampMillis;
    }

    public String getBinlogFile() {
        return binlogFile;
    }

    public long getBinlogPosition() {
        return binlogPosition;
    }

    public String getGtidSet() {
        return gtidSet;
    }

    public long getTimestampMillis() {
        return timestampMillis;
    }

    public Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("binlogFile", binlogFile);
        m.put("binlogPosition", binlogPosition);
        m.put("gtidSet", gtidSet);
        m.put("timestampMillis", timestampMillis);
        return m;
    }

    public String toJson() {
        return com.alibaba.fastjson2.JSON.toJSONString(toMap());
    }

    @Override
    public String toString() {
        return toJson();
    }
}