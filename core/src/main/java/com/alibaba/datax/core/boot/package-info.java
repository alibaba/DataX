/**
 * 启动引导层：bin/datax.sh 与 bin/datax.bat 的 Java 侧实现。
 *
 * <p>约束：只引 java.*；不引 Engine（反射调用）；只用 JDK 8 API；类初始化不碰日志。
 * 违反前两条会让轻量包首次运行 NoClassDefFoundError，护栏见 BootIsolationTest。
 */
package com.alibaba.datax.core.boot;