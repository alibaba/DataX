package com.alibaba.datax.core.boot;

/** 解析结果，默认值与 datax.py 一致。 */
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
    final java.util.List<String> positional = new java.util.ArrayList<String>();

    String job() {
        return positional.size() == 1 ? positional.get(0) : null;
    }
}