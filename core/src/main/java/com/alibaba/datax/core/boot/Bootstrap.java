package com.alibaba.datax.core.boot;

import java.nio.file.Path;

/**
 * bin/datax.sh 与 bin/datax.bat 的入口：参数与 bin/datax.py 一致，但不需要 Python。
 *
 * <p>脚本只负责「找 java、定位 DATAX_HOME、拼启动期 JVM 参数（含 -j/-d 的取值）、
 * 原样递参」，其余全在这里。执行顺序与 datax.py 的 __main__ 逐条对齐：
 * 横幅 → 解析 → --version → -r/-w 模板 → --warmup → job 个数校验 →
 * 引擎 lib 依赖 → 插件依赖 → 拉起 Engine（同一 JVM，见 {@link EngineLauncher}）。
 *
 * <p>本类不 import 任何三方库，也不 import Engine：详见 package-info 的四条硬约束。
 */
public final class Bootstrap {

    private Bootstrap() {
    }

    public static void main(String[] argv) {
        // py 只在 argv 里出现独立的 -V/--version 时不打横幅（-dV 这类合写仍打）
        if (!hasVersionToken(argv)) {
            System.out.print(Version.banner());
            System.out.flush();
        }

        Options options;
        try {
            options = OptionParser.parse(argv);
        } catch (BootException usage) {
            System.err.println(OptionParser.usage());
            System.err.println();
            System.err.println("datax.sh: error: " + usage.getMessage());
            System.err.flush();
            System.exit(usage.exitCode());
            return;
        }

        if (options.version) {
            System.out.println(Version.version());
            System.exit(ExitCode.OK);
            return;
        }
        if (options.help) {
            System.out.print(OptionParser.help());
            System.exit(ExitCode.OK);
            return;
        }

        Path home = Platform.dataxHome();
        if (options.reader != null && options.writer != null) {
            System.out.print(Template.render(home, options.reader, options.writer));
            System.exit(ExitCode.OK);
            return;
        }
        if (options.warmup != null) {
            System.exit(Warmup.run(home, options.warmup) ? ExitCode.OK : ExitCode.FAIL);
            return;
        }
        if (options.job() == null) {
            System.out.print(OptionParser.help());
            System.exit(ExitCode.FAIL);
            return;
        }

        // 轻量版：启动 Engine 前先补齐引擎 lib（含 stream 自检也要），再按插件粒度补齐。
        // 全量包没有 deps-pom.xml，两步都无感跳过。
        if (!Deps.ensureEngine(home)) {
            System.exit(ExitCode.FAIL);
            return;
        }
        for (String[] plugin : JobConfig.plugins(options.job())) {
            if (!Deps.ensurePlugin(home, plugin[0], plugin[1])) {
                System.exit(ExitCode.FAIL);
                return;
            }
        }

        Signals.install();
        try {
            EngineLauncher.run(home, options);
        } catch (BootException failure) {
            System.err.println("[Error] " + failure.getMessage());
            System.err.flush();
            System.exit(failure.exitCode());
        }
    }

    private static boolean hasVersionToken(String[] argv) {
        for (String arg : argv) {
            if ("-V".equals(arg) || "--version".equals(arg)) {
                return true;
            }
        }
        return false;
    }
}