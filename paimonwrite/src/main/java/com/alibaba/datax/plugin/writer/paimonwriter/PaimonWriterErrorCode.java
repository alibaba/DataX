package com.alibaba.datax.plugin.writer.paimonwriter;

import com.alibaba.datax.common.spi.ErrorCode;

public enum PaimonWriterErrorCode implements ErrorCode {
    PAIMON_ERROR_DB("Paimon Error DB", "数据库不存在或创建数据库失败."),
    PAIMON_ERROR_TABLE("Paimon Error Table", "表不存在或创建表失败."),
    PAIMON_PARAM_LOST("Paimon Param Lost", "您缺失了必须填写的参数值."),
    PAIMON_PARAM_ERROR("Paimon Param Error", "参数取值非法."),
    PAIMON_TYPE_ERROR("Paimon Type Error", "列类型无法映射到 Paimon 类型."),
    PAIMON_CATALOG_ERROR("Paimon Catalog Error", "创建 Paimon Catalog 失败."),
    PAIMON_WRITE_ERROR("Paimon Write Error", "写入 Paimon 失败."),
    PAIMON_COMMIT_ERROR("Paimon Commit Error", "提交 Paimon 事务失败."),
    HDFS_CONNECT_ERROR("Hdfs Connect Error", "与HDFS建立连接时出现IO异常."),
    KERBEROS_LOGIN_ERROR("Hdfs Login Error", "KERBEROS认证失败");

    private final String code;
    private final String description;

    PaimonWriterErrorCode(String code, String description) {
        this.code = code;
        this.description = description;
    }

    @Override
    public String getCode() {
        return this.code;
    }

    @Override
    public String getDescription() {
        return this.description;
    }

    @Override
    public String toString() {
        return String.format("Code:[%s], Description:[%s].", this.code,
                this.description);
    }
}