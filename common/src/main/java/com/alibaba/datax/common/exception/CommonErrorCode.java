package com.alibaba.datax.common.exception;

import com.alibaba.datax.common.spi.ErrorCode;
import com.alibaba.datax.common.util.MessageSource;

/**
 * 通用错误码。
 *
 * <p>描述通过 {@link MessageSource} 在运行时按当前 locale 解析，可在 LocalStrings 里
 * 按 errorcode.* 覆盖；取不到时用内置中文描述兜底。
 */
public enum CommonErrorCode implements ErrorCode {

    CONFIG_ERROR("Common-00", "errorcode.config_error", "您提供的配置文件存在错误信息，请检查您的作业配置 ."),
    CONVERT_NOT_SUPPORT("Common-01", "errorcode.convert_not_support", "同步数据出现业务脏数据情况，数据类型转换错误 ."),
    CONVERT_OVER_FLOW("Common-02", "errorcode.convert_over_flow", "同步数据出现业务脏数据情况，数据类型转换溢出 ."),
    RETRY_FAIL("Common-10", "errorcode.retry_fail", "方法调用多次仍旧失败 ."),
    RUNTIME_ERROR("Common-11", "errorcode.runtime_error", "运行时内部调用错误 ."),
    HOOK_INTERNAL_ERROR("Common-12", "errorcode.hook_internal_error", "Hook运行错误 ."),
    SHUT_DOWN_TASK("Common-20", "errorcode.shut_down_task", "Task收到了shutdown指令，为failover做准备"),
    WAIT_TIME_EXCEED("Common-21", "errorcode.wait_time_exceed", "等待时间超出范围"),
    TASK_HUNG_EXPIRED("Common-22", "errorcode.task_hung_expired", "任务hung住，Expired"),
    DRIVER_LOAD_ERROR("Common-13", "errorcode.driver_load_error", "依赖加载错误. 请确认 driverVersion 配置正确，且插件 ext_libs 目录存在对应版本的依赖.");

    private final String code;

    /**
     * LocalStrings 里的 key。
     */
    private final String messageKey;

    /**
     * 内置的中文描述，LocalStrings 里取不到时用它兜底。
     * 注意：不能在构造时用 MessageSource 求值——枚举常量只会在类初始化时
     * 求值一次，那样会把当时的 locale 永久冻结住。
     */
    private final String fallbackDescription;

    private CommonErrorCode(String code, String messageKey, String fallbackDescription) {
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
        String description = MessageSource.loadResourceBundle(CommonErrorCode.class)
                .message(this.messageKey);
        return null == description ? this.fallbackDescription : description;
    }

    @Override
    public String toString() {
        return String.format("Code:[%s], Describe:[%s]", this.code,
                this.getDescription());
    }

}