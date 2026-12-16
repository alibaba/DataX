package com.alibaba.datax.core.boot;

/**
 * 带退出码的启动失败。解析/校验类不在内部 System.exit，抛这个异常由
 * {@link Bootstrap} 统一收口，便于单测直接断言。
 */
final class BootException extends Exception {

    private static final long serialVersionUID = 1L;

    private final int exitCode;

    BootException(int exitCode, String message) {
        super(message);
        this.exitCode = exitCode;
    }

    int exitCode() {
        return exitCode;
    }
}