/**
 * 启动引导层：bin/datax.sh 与 bin/datax.bat 只做「找 java、找 DATAX_HOME、拼启动期
 * JVM 参数、原样递参」，其余启动逻辑（参数解析、版本横幅、模板、依赖补齐、warmup、
 * 拉起 Engine）全在本包，与保留的 bin/datax.py 行为对齐。
 *
 * <p><b>本包的四条硬约束</b>（违反会让轻量包首次运行直接 NoClassDefFoundError）：
 * <ol>
 *   <li>只允许 import {@code java.*} / {@code javax.*}。本包在「引擎 lib 的三方 jar
 *       还没下载」时就要能跑：--version / --help / -r,-w / --warmup 全程离线可用。
 *       一旦引用 slf4j / fastjson / commons-lang，轻量包首跑即崩。</li>
 *   <li>不引用 {@code com.alibaba.datax.core.Engine} 及 common 的任何类型，
 *       Engine 用字符串反射加载（见 {@code EngineLauncher}）。</li>
 *   <li>只用 JDK 8 的 API（运行时支持 8~21）。例如 ProcessHandle 是 9+，不能用。</li>
 *   <li>类初始化不得有副作用：不许 static Logger、不许静态块读配置。
 *       logback 的 {@code ${log.file.name}} / {@code ${loglevel}} 靠 System property
 *       注入，必须早于第一次创建 Logger。</li>
 * </ol>
 *
 * <p>单进程：本包不 fork 第二个 DataX JVM。依赖补齐后在<b>同一 JVM 内</b>用
 * URLClassLoader（parent 为 platform/ext，不是 app）加载未改动的 Engine 并调用其
 * main；退出码由 Engine 自己的 System.exit 决定。
 *
 * <p>护栏测试：{@code BootIsolationTest} 用「classpath 只有 core 的 classes/jar」的
 * 子 JVM 跑本包入口，任何三方泄漏都会立刻暴露。
 */
package com.alibaba.datax.core.boot;