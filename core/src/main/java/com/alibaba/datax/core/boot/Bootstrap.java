package com.alibaba.datax.core.boot;

import java.nio.file.Path;
import java.util.Arrays;

/**
 * bin/datax.sh 与 bin/datax.bat 的 Java 侧入口：解析参数后分派到版本/帮助/模板/warmup/作业。
 *
 * <p>脚本先跑一次 {@code --prepare-engine}（补齐引擎 lib，离线路径直接跳过），
 * 再用完整的 lib/* 启动本类跑作业。
 */
public final class Bootstrap {

    private static final String PREPARE = "--prepare-engine";

    private Bootstrap() {
    }

    public static void main(String[] argv) {
        if (argv.length > 0 && PREPARE.equals(argv[0])) {
            System.exit(prepare(Arrays.copyOfRange(argv, 1, argv.length)));
            return;
        }

        Options options;
        try {
            options = OptionParser.parse(argv);
        } catch (BootException usage) {
            System.out.print(Version.banner());
            System.err.println(OptionParser.usage());
            System.err.println("datax: error: " + usage.getMessage());
            System.err.flush();
            System.exit(usage.exitCode());
            return;
        }

        // --version 只输出裸版本号（-dV 这类合写也算），其余场景先打横幅
        if (options.version) {
            System.out.println(Version.version());
            System.exit(ExitCode.OK);
            return;
        }
        System.out.print(Version.banner());
        System.out.flush();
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

        // classpath 在 JVM 启动时定死，引擎依赖必须已由 prepare 步补好
        if (!Deps.engineReady(home)) {
            System.err.println("[DataX] 错误：引擎依赖未就绪（lib/deps-pom.xml 与 lib/.deps-ok 不匹配）。"
                    + "请通过 bin/datax.sh 或 bin\\datax.bat 启动；仍失败可删掉 lib/.deps-ok 重试");
            System.exit(ExitCode.FAIL);
            return;
        }
        // 先设 -p 的 -D：job 里的 ${var} 要在解析前替换掉
        EngineLauncher.applyParams(options.params);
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
            System.err.println("[DataX] 错误：" + failure.getMessage());
            System.err.flush();
            System.exit(failure.exitCode());
        } catch (RuntimeException unexpected) {
            // 非法路径等 unchecked：给一行人话，不要把栈甩给用户
            System.err.println("[DataX] 错误：" + unexpected);
            System.err.flush();
            System.exit(ExitCode.FAIL);
        }
    }

    /** 只补引擎依赖；版本号/帮助/模板是离线路径，不触发下载。解析错误留给正式 JVM 报。 */
    private static int prepare(String[] argv) {
        Options options;
        try {
            options = OptionParser.parse(argv);
        } catch (BootException usage) {
            return ExitCode.OK;
        }
        if (options.version || options.help) {
            return ExitCode.OK;
        }
        if (options.reader != null && options.writer != null) {
            return ExitCode.OK;
        }
        if (options.warmup == null && options.job() == null) {
            return ExitCode.OK;
        }
        return Deps.ensureEngine(Platform.dataxHome()) ? ExitCode.OK : ExitCode.FAIL;
    }
}