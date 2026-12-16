package com.alibaba.datax.core.boot;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;

/**
 * 版本号与版权横幅，对齐 datax.py 的 resolveDataxVersion / printCopyright。
 *
 * <p>版本由构建期 maven 资源过滤写进 core 的 LocalStrings.properties，这里从本类
 * 所在的 classpath（发行包里就是 lib/datax-core-*.jar）读回来，因此发版号与用户看到
 * 的横幅始终一致；读不到退回历史上一直用的 3.0。
 *
 * <p>不用 Properties.load 之外的解析：该文件含大量 \\uXXXX 转义且没有 section 头，
 * 但 Properties 格式本身是合法的，逐行取 datax.version 即可（与 py 一致，只认一行）。
 */
final class Version {

    private static final String RESOURCE =
            "/com/alibaba/datax/core/util/LocalStrings.properties";
    private static final String FALLBACK = "3.0";
    private static final String PREFIX = "datax.version=";

    private Version() {
    }

    /** 形如 DATAX-OPENSOURCE-3.0.7。 */
    static String version() {
        return "DATAX-OPENSOURCE-" + raw();
    }

    static String raw() {
        InputStream in = Version.class.getResourceAsStream(RESOURCE);
        if (in == null) {
            return FALLBACK;
        }
        try {
            BufferedReader reader =
                    new BufferedReader(new InputStreamReader(in, "UTF-8"));
            String line;
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                if (!line.startsWith(PREFIX)) {
                    continue;
                }
                String value = line.substring(PREFIX.length()).trim();
                // 未被资源过滤替换的占位符（${datax.version}）不算版本号
                if (!value.isEmpty() && value.indexOf('$') < 0) {
                    return value;
                }
            }
        } catch (Exception ignored) {
            // 读不到就退回默认值，与 py 的 except 一致
        } finally {
            try {
                in.close();
            } catch (Exception ignored) {
                // 关闭失败不影响版本号
            }
        }
        return FALLBACK;
    }

    /** 与 py printCopyright 的输出逐字节一致（含前后空行）。 */
    static String banner() {
        return "\nDataX (" + version() + "), From Alibaba !\n"
                + "Copyright (C) 2010-2027, Alibaba Group. All Rights Reserved.\n\n\n";
    }
}