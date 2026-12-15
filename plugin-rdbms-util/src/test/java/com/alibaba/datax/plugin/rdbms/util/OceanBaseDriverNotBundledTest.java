package com.alibaba.datax.plugin.rdbms.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * plugin-rdbms-util 是所有 rdbms 系插件的公共依赖，它声明的 compile 依赖会经
 * assembly 的 {@code dependencySet(scope=runtime)} 进入每个插件的 libs/。
 *
 * <p>历史上这里声明过 {@code com.oceanbase:oceanbase-client}，导致 46 个插件各带一份
 * 1 MiB 的 OceanBase 驱动（合计 48 MiB），而 util 自身只用驱动类名字符串
 * （{@link DataBaseType#OceanBase}），并不在编译期引用驱动类。驱动改由真正连
 * OceanBase 的插件（oceanbasev10reader/writer、obhbasereader/writer）自己声明。
 *
 * <p>本用例把这个边界钉住：谁再把驱动加回 util，这里会失败。
 */
public class OceanBaseDriverNotBundledTest {

    @Test
    @DisplayName("util 的 classpath 不含 OceanBase 驱动（驱动归各 OceanBase 插件自己声明）")
    public void oceanbaseDriverIsNotOnUtilClasspath() {
        assertThrows(ClassNotFoundException.class,
                () -> Class.forName("com.oceanbase.jdbc.Driver"));
        assertThrows(ClassNotFoundException.class,
                () -> Class.forName("com.alipay.oceanbase.jdbc.Driver"));
    }

    @Test
    @DisplayName("OceanBase 仍只按驱动类名引用，不产生编译期依赖")
    public void oceanbaseIsReferencedByDriverClassNameOnly() {
        org.junit.jupiter.api.Assertions.assertEquals(
                "com.alipay.oceanbase.jdbc.Driver", DataBaseType.OceanBase.getDriverClassName());
    }
}