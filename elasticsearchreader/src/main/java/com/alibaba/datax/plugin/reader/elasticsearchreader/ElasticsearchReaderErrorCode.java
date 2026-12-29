package com.alibaba.datax.plugin.reader.elasticsearchreader;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.spi.ErrorCode;

enum ElasticsearchReaderErrorCode implements ErrorCode {
    CONFIG("ElasticsearchReader-01", "配置错误"),
    REQUEST("ElasticsearchReader-02", "请求失败"),
    RESPONSE("ElasticsearchReader-03", "响应数据错误");

    private final String code;
    private final String description;

    ElasticsearchReaderErrorCode(String code, String description) {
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
