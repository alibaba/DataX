package com.alibaba.datax.core.boot;

/** 解析结果，字段与 datax.py 的 optparse options 一一对应（默认值也一致）。 */
final class Options {

    String jvmParameters;
    String jobid = "-1";
    String mode = "standalone";
    String params;
    String reader;
    String writer;
    String warmup;
    boolean remoteDebug;
    String loglevel = "info";
    boolean version;
    boolean help;
    /** 位置参数：job 的本地路径或 URL。py 允许多个，由 main 校验个数。 */
    final java.util.List<String> positional = new java.util.ArrayList<String>();

    String job() {
        return positional.size() == 1 ? positional.get(0) : null;
    }
}