package com.alibaba.datax.core.boot;

import java.io.File;
import java.lang.reflect.Method;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.nio.file.Paths;

/** 平台判定与安装根定位；只用 JDK。 */
final class Platform {

    private Platform() {
    }

    static boolean isWindows() {
        return System.getProperty("os.name", "").toLowerCase().contains("win");
    }

    /**
     * DATAX_HOME 由启动脚本以 -Ddatax.home 传入（脚本自身路径的上一级）。
     *
     * <p>兜底：直接用 java 命令调本类时（测试/排障）没有这个属性，就按本类的
     * 代码位置推：{@code <home>/lib/datax-core-*.jar} 或 {@code <home>/conf} 的上两级；
     * 推不出来退回 user.dir。脚本路径正常时永远走第一条。
     */
    static Path dataxHome() {
        String property = System.getProperty("datax.home");
        if (property != null && !property.trim().isEmpty()) {
            return Paths.get(property).toAbsolutePath().normalize();
        }
        try {
            File code = new File(Platform.class.getProtectionDomain()
                    .getCodeSource().getLocation().toURI());
            // <home>/lib/xxx.jar -> <home>；<home>/target/classes -> 用 user.dir
            File parent = code.getParentFile();
            if (parent != null && "lib".equals(parent.getName())) {
                return parent.getParentFile().toPath().toAbsolutePath().normalize();
            }
        } catch (URISyntaxException ignored) {
            // 落回 user.dir
        } catch (Exception ignored) {
            // 同上：定位失败不该让启动挂掉
        }
        return Paths.get("").toAbsolutePath().normalize();
    }

    /**
     * 运行期 Engine 类加载器的 parent。
     *
     * <p>必须是 platform（JDK 9+）/ ext（JDK 8），<b>不能是 app</b>：脚本启动本类时
     * classpath 上只有 core jar，若 parent 用 app，parent-first 会把 core 类交回
     * app loader，而轻量包刚下载的三方 jar 只在子 loader 里，Engine 立刻
     * NoClassDefFoundError。
     */
    static ClassLoader parentClassLoader() {
        try {
            Method method = ClassLoader.class.getMethod("getPlatformClassLoader");
            return (ClassLoader) method.invoke(null);
        } catch (Exception java8) {
            return ClassLoader.getSystemClassLoader().getParent();
        }
    }
}