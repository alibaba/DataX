package com.alibaba.datax.core.boot;

import java.io.File;
import java.lang.reflect.InvocationTargetException;
import java.net.InetAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * 在<b>同一个 JVM 内</b>拉起未改动的 Engine（替代 datax.py 的 subprocess.Popen）。
 *
 * <p>为什么必须用 URLClassLoader：JVM 的 -classpath 在启动时定死，而轻量包的三方 jar
 * 是启动之后才下载的。所以脚本只用 core jar 启动本类，依赖补齐后再建一个包含
 * lib/*.jar 的 loader 加载 Engine；parent 必须是 platform/ext 而不是 app，否则
 * parent-first 会把 core 类交回 app loader，新下载的 jar 就看不见。
 *
 * <p>为什么必须设 TCCL：common 的 DriverLoader 要求当前线程上下文类加载器是
 * URLClassLoader（要反射 addURL 追加多版本驱动）；core 的 JarLoader 以
 * JarLoader.class.getClassLoader() 为 parent，正好是这个 loader，插件因此能看到 lib。
 *
 * <p>-p 与 logback 变量都不上命令行：StrUtil.replaceVariable 读 System.getProperty，
 * logback.xml 用 ${log.file.name} / ${loglevel}，进程内 setProperty 即可生效——
 * 前提是<b>早于第一次创建 Logger</b>，所以本包不碰 slf4j。
 */
final class EngineLauncher {

    private EngineLauncher() {
    }

    static void run(Path home, Options options) throws BootException {
        String job = JobConfig.resolveJobResource(options.job());

        setIfAbsent("datax.home", home.toString());
        setIfAbsent("logback.configurationFile",
                home.resolve("conf").resolve("logback.xml").toString());
        setIfAbsent("logback.statusListenerClass", "ch.qos.logback.core.status.NopStatusListener");
        if (options.loglevel != null && !options.loglevel.isEmpty()) {
            System.setProperty("loglevel", options.loglevel);
        }
        System.setProperty("log.file.name", JvmParams.logFileName(job));
        applyParams(options.params);

        if (options.remoteDebug) {
            System.out.println("local ip:  " + localIp());
        }

        URLClassLoader loader = new URLClassLoader(engineUrls(home), Platform.parentClassLoader());
        Thread.currentThread().setContextClassLoader(loader);
        String[] engineArgs = new String[]{
                "-mode", options.mode == null || options.mode.isEmpty() ? "standalone" : options.mode,
                "-jobid", options.jobid == null || options.jobid.isEmpty() ? "-1" : options.jobid,
                "-job", job,
        };
        try {
            Class<?> engine = Class.forName("com.alibaba.datax.core.Engine", true, loader);
            engine.getMethod("main", String[].class).invoke(null, (Object) engineArgs);
            // Engine.main 自己 System.exit，正常走不到这里
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw new BootException(ExitCode.FAIL, "Engine 启动失败：" + cause);
        } catch (Exception e) {
            throw new BootException(ExitCode.FAIL, "Engine 加载失败：" + e);
        }
    }

    /**
     * -p 里的 -D&lt;key&gt;=&lt;value&gt; 直接设成 system property。
     *
     * <p>与 py 的有意差异：py 把整串当 JVM 参数传给子进程，因此 -p 里混进 -Xmx2g 之类
     * 也能生效；单进程下 JVM 已经起来了，非 -D 的参数无法追加，这里告警并忽略
     * （堆参数请走 -j）。
     */
    private static void applyParams(String params) {
        for (String param : JvmParams.split(params)) {
            if (!param.startsWith("-D")) {
                System.err.println("[Warn] -p 只支持 -D<key>=<value>，已忽略：" + param
                        + "（JVM 参数请用 -j）");
                continue;
            }
            String body = param.substring(2);
            int eq = body.indexOf('=');
            if (eq < 0) {
                System.setProperty(body, "");
            } else {
                System.setProperty(body.substring(0, eq), body.substring(eq + 1));
            }
        }
    }

    private static URL[] engineUrls(Path home) throws BootException {
        Path lib = home.resolve("lib");
        List<File> jars = new ArrayList<File>();
        File[] children = lib.toFile().listFiles();
        if (children != null) {
            for (File child : children) {
                if (child.isFile() && child.getName().endsWith(".jar")) {
                    jars.add(child);
                }
            }
        }
        // 排序：同名类由字典序在前的 jar 提供，避免 -cp lib/* 的文件系统顺序漂移
        jars.sort(new java.util.Comparator<File>() {
            @Override
            public int compare(File left, File right) {
                return left.getName().compareTo(right.getName());
            }
        });
        List<URL> urls = new ArrayList<URL>();
        try {
            for (File jar : jars) {
                urls.add(jar.toURI().toURL());
            }
            if (!Platform.isWindows()) {
                // py 的 CLASS_PATH 在非 Windows 是 "<home>/lib/*:."
                urls.add(new File(".").toURI().toURL());
            }
        } catch (Exception e) {
            throw new BootException(ExitCode.FAIL, "构造 classpath 失败：" + e);
        }
        if (jars.isEmpty() && !Files.isDirectory(lib)) {
            throw new BootException(ExitCode.FAIL, "缺少引擎 lib 目录：" + lib);
        }
        return urls.toArray(new URL[urls.size()]);
    }

    private static void setIfAbsent(String key, String value) {
        if (System.getProperty(key) == null) {
            System.setProperty(key, value);
        }
    }

    private static String localIp() {
        try {
            return InetAddress.getLocalHost().getHostAddress();
        } catch (Exception any) {
            return "Unknown";
        }
    }

    /** 供测试断言：lib 下 jar 的排序结果。 */
    static List<String> jarNames(Path home) {
        List<String> names = new ArrayList<String>();
        File[] children = home.resolve("lib").toFile().listFiles();
        if (children != null) {
            for (File child : children) {
                if (child.isFile() && child.getName().endsWith(".jar")) {
                    names.add(child.getName());
                }
            }
        }
        java.util.Collections.sort(names);
        return Arrays.asList(names.toArray(new String[names.size()]));
    }
}