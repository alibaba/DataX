package com.alibaba.datax.plugin.reader.httpreader;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.spi.ErrorCode;

enum HttpReaderErrorCode implements ErrorCode {
    CONFIG("HttpReader-01", "配置错误"),
    REQUEST("HttpReader-02", "请求失败"),
    RESPONSE("HttpReader-03", "响应数据错误");

    private final String code;
    private final String description;

    HttpReaderErrorCode(String code, String description) {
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

    DataXException error(String message) {
        return DataXException.asDataXException(this, message);
    }
}
