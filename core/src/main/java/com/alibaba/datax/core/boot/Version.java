package com.alibaba.datax.core.boot;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;

/** 版本号读 core jar 内构建期过滤好的 LocalStrings.properties，读不到退回 3.0。 */
final class Version {

    private static final String RESOURCE =
            "/com/alibaba/datax/core/util/LocalStrings.properties";
    private static final String PREFIX = "datax.version=";

    private Version() {
    }

    static String version() {
        return "DATAX-OPENSOURCE-" + raw();
    }

    static String raw() {
        try (InputStream in = Version.class.getResourceAsStream(RESOURCE)) {
            if (in == null) {
                return "3.0";
            }
            BufferedReader reader = new BufferedReader(new InputStreamReader(in, "UTF-8"));
            String line;
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                if (!line.startsWith(PREFIX)) {
                    continue;
                }
                String value = line.substring(PREFIX.length()).trim();
                // 没被资源过滤替换的 ${datax.version} 不算版本号
                if (!value.isEmpty() && value.indexOf('$') < 0) {
                    return value;
                }
            }
        } catch (Exception ignored) {
            // 读不到退回默认值
        }
        return "3.0";
    }

    static String banner() {
        return "DataX (" + version() + "), From Alibaba !\n"
                + "Copyright (C) 2010-2027, Alibaba Group. All Rights Reserved.\n";
    }
}