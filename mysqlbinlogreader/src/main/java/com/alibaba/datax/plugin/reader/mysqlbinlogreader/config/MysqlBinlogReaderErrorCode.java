package com.alibaba.datax.plugin.reader.mysqlbinlogreader.config;

import com.alibaba.datax.common.spi.ErrorCode;

/**
 * 错误码。具体报错文案（Access denied 等）以集成实测为准。
 * 见 design/mysqlbinlogreader-tech-design.md §7。
 */
public enum MysqlBinlogReaderErrorCode implements ErrorCode {

    CONF_ERROR("MysqlBinlogReader-01", "配置错误：参数缺失/类型/成对/互斥/未知键/正则非法/外层凭据/连接三元组冲突."),
    CONNECT_ERROR("MysqlBinlogReader-02", "连接错误：探活失败/握手失败/复制权限不足."),
    SERVER_NOT_READY("MysqlBinlogReader-03", "源库不满足读取条件：log_bin/binlog_format/binlog_row_image/binlog_row_value_options/gtid_mode."),
    POSITION_ERROR("MysqlBinlogReader-04", "位点错误：起点已清理/GTID 已 purged/位点不在事务边界/终点早于起点."),
    SCHEMA_MISMATCH("MysqlBinlogReader-05", "表结构不一致：DDL 跟踪失败后重拉不匹配/投影多表结构不一致/字符集不支持."),
    EVENT_DESERIALIZE_ERROR("MysqlBinlogReader-06", "事件反序列化失败：不支持的事件类型或数据无法还原."),
    RETRY_EXHAUSTED("MysqlBinlogReader-08", "断连重试次数耗尽.");

    private final String code;
    private final String description;

    MysqlBinlogReaderErrorCode(String code, String description) {
        this.code = code;
        this.description = description;
    }

    @Override
    public String getCode() {
        return code;
    }

    @Override
    public String getDescription() {
        return description;
    }

    @Override
    public String toString() {
        return String.format("Code:[%s], Description:[%s]. ", code, description);
    }
}