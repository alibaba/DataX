package com.alibaba.datax.core.util;

import com.alibaba.datax.common.spi.ErrorCode;
import com.alibaba.datax.common.util.MessageSource;

/**
 * TODO: 根据现有日志数据分析各类错误，进行细化。
 * 
 * <p>请不要格式化本类代码</p>
 */
public enum FrameworkErrorCode implements ErrorCode {

	INSTALL_ERROR("Framework-00", "errorcode.install_error", "DataX引擎安装错误, 请联系您的运维解决 ."),
	ARGUMENT_ERROR("Framework-01", "errorcode.argument_error", "DataX引擎运行错误，该问题通常是由于内部编程错误引起，请联系DataX开发团队解决 ."),
	RUNTIME_ERROR("Framework-02", "errorcode.runtime_error", "DataX引擎运行过程出错，具体原因请参看DataX运行结束时的错误诊断信息  ."),
	CONFIG_ERROR("Framework-03", "errorcode.config_error", "DataX引擎配置错误，该问题通常是由于DataX安装错误引起，请联系您的运维解决 ."),
    SECRET_ERROR("Framework-04", "errorcode.secret_error", "DataX引擎加解密出错，该问题通常是由于DataX密钥配置错误引起，请联系您的运维解决 ."),
    HOOK_LOAD_ERROR("Framework-05", "errorcode.hook_load_error", "加载外部Hook出现错误，通常是由于DataX安装引起的"),
    HOOK_FAIL_ERROR("Framework-06", "errorcode.hook_fail_error", "执行外部Hook出现错误"),

    PLUGIN_INSTALL_ERROR("Framework-10", "errorcode.plugin_install_error", "DataX插件安装错误, 该问题通常是由于DataX安装错误引起，请联系您的运维解决 ."),
    PLUGIN_NOT_FOUND("Framework-11", "errorcode.plugin_not_found", "DataX插件配置错误, 该问题通常是由于DataX安装错误引起，请联系您的运维解决 ."),
    PLUGIN_INIT_ERROR("Framework-12", "errorcode.plugin_init_error", "DataX插件初始化错误, 该问题通常是由于DataX安装错误引起，请联系您的运维解决 ."),
    PLUGIN_RUNTIME_ERROR("Framework-13", "errorcode.plugin_runtime_error", "DataX插件运行时出错, 具体原因请参看DataX运行结束时的错误诊断信息 ."),
    PLUGIN_DIRTY_DATA_LIMIT_EXCEED("Framework-14", "errorcode.plugin_dirty_data_limit_exceed", "DataX传输脏数据超过用户预期，该错误通常是由于源端数据存在较多业务脏数据导致，请仔细检查DataX汇报的脏数据日志信息, 或者您可以适当调大脏数据阈值 ."),
    PLUGIN_SPLIT_ERROR("Framework-15", "errorcode.plugin_split_error", "DataX插件切分出错, 该问题通常是由于DataX各个插件编程错误引起，请联系DataX开发团队解决"),
    KILL_JOB_TIMEOUT_ERROR("Framework-16", "errorcode.kill_job_timeout_error", "kill 任务超时，请联系PE解决"),
    START_TASKGROUP_ERROR("Framework-17", "errorcode.start_taskgroup_error", "taskGroup启动失败,请联系DataX开发团队解决"),
    CALL_DATAX_SERVICE_FAILED("Framework-18", "errorcode.call_datax_service_failed", "请求 DataX Service 出错."),
    CALL_REMOTE_FAILED("Framework-19", "errorcode.call_remote_failed", "远程调用失败"),
    KILLED_EXIT_VALUE("Framework-143", "errorcode.killed_exit_value", "Job 收到了 Kill 命令.");

    private final String code;

    /**
     * LocalStrings 里的 key。为 null 说明该错误码没有走 i18n，只用 fallback。
     */
    private final String messageKey;

    /**
     * 内置的中文描述，LocalStrings 里取不到时用它兜底。
     * 注意：不能在构造时用 MessageSource 求值——枚举常量只会在类初始化时
     * 求值一次，那样会把当时的 locale 永久冻结住。
     */
    private final String fallbackDescription;

    private FrameworkErrorCode(String code, String messageKey, String fallbackDescription) {
        this.code = code;
        this.messageKey = messageKey;
        this.fallbackDescription = fallbackDescription;
    }

    @Override
    public String getCode() {
        return this.code;
    }

    /**
     * 运行时按当前 locale 解析描述，这样 MessageSource.init() 之后切换语言也能生效。
     */
    @Override
    public String getDescription() {
        String description = MessageSource.loadResourceBundle(FrameworkErrorCode.class)
                .message(this.messageKey);
        return null == description ? this.fallbackDescription : description;
    }

    @Override
    public String toString() {
        return String.format("Code:[%s], Description:[%s]. ", this.code,
                this.getDescription());
    }

    /**
     * 通过 "Framework-143" 来标示 任务是 Killed 状态
     */
    public int toExitValue() {
        if (this == FrameworkErrorCode.KILLED_EXIT_VALUE) {
            return 143;
        } else {
            return 1;
        }
    }

}