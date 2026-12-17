/**
 * 启动引导层：bin/datax.sh、bin\datax.bat、bin/datax.py 的 Java 侧实现。
 *
 * <p>三个入口脚本只做四件事：定位 DATAX_HOME、找 java、拼启动期 JVM 参数
 * （含机械提取 -j/-d）、原样递参。它们先跑一次 {@code Bootstrap --prepare-engine}
 * 补齐引擎 lib（classpath 在 JVM 启动时定死），再用 lib/* 起正式 JVM。
 *
 * <p>约束：prepare 与离线路径（--version/--help/-r,-w/--warmup）只引 java.*，
 * 那时三方 jar 还没下载；作业路径可用 fastjson2 与 common（引擎 lib 已就位）。
 * 不编译期依赖 Engine（反射调用）；只用 JDK 8 API；类初始化不碰日志。
 * 违反前两条会让轻量包首次运行 NoClassDefFoundError。
 */
package com.alibaba.datax.core.boot;