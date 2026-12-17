package com.alibaba.datax.core.boot;

/** 带退出码的启动失败；由 Bootstrap 统一收口，便于单测。 */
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