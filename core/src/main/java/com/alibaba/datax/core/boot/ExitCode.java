package com.alibaba.datax.core.boot;

/**
 * 退出码，与 bin/datax.py 的 RET_STATE 对齐。
 *
 * <p>py 里 FAIL 是 -1，POSIX 进程退出码只有低 8 位，shell 看到的是 255；
 * 这里直接写 255，避免 Java 的 System.exit(-1) 让人误以为是别的值。
 * 作业正常跑完的退出码由 Engine 自己 System.exit 决定，本包不接管。
 */
final class ExitCode {

    static final int OK = 0;
    static final int FAIL = 255;
    /** py 收到 2/3/15 信号后统一退 143。 */
    static final int KILL = 143;
    /** optparse 的 parser.error() 用 2。 */
    static final int USAGE = 2;

    private ExitCode() {
    }
}