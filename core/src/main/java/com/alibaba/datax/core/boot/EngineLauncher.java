package com.alibaba.datax.core.boot;

import java.lang.reflect.InvocationTargetException;
import java.net.InetAddress;
import java.nio.file.Path;

/**
 * 拉起 Engine：同一 JVM 内反射调用 Engine.main，不另起进程。
 *
 * <p>引擎 lib 由脚本的 prepare 步在 JVM 启动前补齐，所以这里直接用系统 classpath。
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
        // 必须早于第一次创建 Logger：logback.xml 读 ${log.file.name} / ${loglevel}
        System.setProperty("log.file.name", JvmParams.logFileName(job));

        if (options.remoteDebug) {
            System.out.println("local ip:  " + localIp());
        }

        String[] engineArgs = new String[]{
                "-mode", options.mode == null || options.mode.isEmpty() ? "standalone" : options.mode,
                "-jobid", options.jobid == null || options.jobid.isEmpty() ? "-1" : options.jobid,
                "-job", job,
        };
        try {
            Class<?> engine = Class.forName("com.alibaba.datax.core.Engine");
            engine.getMethod("main", String[].class).invoke(null, (Object) engineArgs);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            cause.printStackTrace();
            throw new BootException(ExitCode.FAIL, "Engine 启动失败：" + cause);
        } catch (Exception e) {
            e.printStackTrace();
            throw new BootException(ExitCode.FAIL, "Engine 加载失败：" + e);
        }
    }

    /**
     * -p 的 -D 设成 system property（StrUtil.replaceVariable 读它）。
     * 必须早于 JobConfig 解析 job，否则替换拿不到值。
     */
    static void applyParams(String params) {
        for (String param : JvmParams.split(params)) {
            if (!param.startsWith("-D")) {
                System.err.println("[DataX] -p 只支持 -D<key>=<value>，已忽略：" + param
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
}