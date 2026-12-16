package com.alibaba.datax.core.boot;

import java.io.File;
import java.nio.file.Path;
import java.nio.file.Paths;

final class Platform {

    private Platform() {
    }

    static boolean isWindows() {
        return System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).contains("win");
    }

    /** 由启动脚本以 -Ddatax.home 传入；直接用 java 调本类时按 jar 位置兜底。 */
    static Path dataxHome() {
        String property = System.getProperty("datax.home");
        if (property != null && !property.trim().isEmpty()) {
            return Paths.get(property).toAbsolutePath().normalize();
        }
        try {
            File code = new File(Platform.class.getProtectionDomain()
                    .getCodeSource().getLocation().toURI());
            File parent = code.getParentFile();
            if (parent != null && "lib".equals(parent.getName())) {
                return parent.getParentFile().toPath().toAbsolutePath().normalize();
            }
        } catch (Exception ignored) {
            // 定位失败退回 user.dir
        }
        return Paths.get("").toAbsolutePath().normalize();
    }

    static Path pluginDir(Path home, String type, String name) {
        return home.resolve("plugin").resolve(type).resolve(name);
    }
}
