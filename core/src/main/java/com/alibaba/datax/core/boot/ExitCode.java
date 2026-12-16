package com.alibaba.datax.core.boot;

/** 退出码。作业本身的退出码由 Engine 自己 System.exit 决定。 */
final class ExitCode {

    static final int OK = 0;
    /** 失败统一 255：shell 退出码只有 0-255。 */
    static final int FAIL = 255;
    static final int KILL = 143;
    static final int USAGE = 2;

    private ExitCode() {
    }
}