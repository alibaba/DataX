package com.alibaba.datax.core.boot;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * 参数解析，对齐 datax.py 的 optparse 定义（选项名、默认值、语义一致）。
 *
 * <p>支持的写法：{@code -p "-Dk=v"}、{@code -p"-Dk=v"}（粘连）、{@code --params=...}、
 * {@code --params ...}、短选项合写 {@code -dV}、{@code --} 之后全按位置参数。
 *
 * <p><b>不支持长选项缩写</b>（optparse 允许 {@code --vers}）。这是刻意的：启动脚本要
 * 机械提取 {@code -j}/{@code -d} 的值来拼启动期 JVM 参数，若这里接受缩写而脚本只认全名，
 * 会出现「Java 认为参数合法、但堆参数没上命令行」的静默不一致。缩写一律报错。
 *
 * <p>解析失败抛 {@link BootException}（退出码 2，与 optparse 的 parser.error 一致），
 * 不在内部 System.exit，便于单测。
 */
final class OptionParser {

    /** optparse 的 _negative_number_matcher：这类 token 当位置参数，不当选项。 */
    private static final Pattern NEGATIVE_NUMBER =
            Pattern.compile("^-\\d+$|^-\\d*\\.\\d+$");

    private static final Map<String, Spec> LONG = new LinkedHashMap<String, Spec>();
    private static final Map<Character, Spec> SHORT = new LinkedHashMap<Character, Spec>();

    private static final class Spec {
        final String longName;
        final Character shortName;
        final boolean takesValue;
        final String metavar;
        final String help;

        Spec(String longName, Character shortName, boolean takesValue,
             String metavar, String help) {
            this.longName = longName;
            this.shortName = shortName;
            this.takesValue = takesValue;
            this.metavar = metavar;
            this.help = help;
        }
    }

    private static void register(String longName, Character shortName, boolean takesValue,
                                 String metavar, String help) {
        Spec spec = new Spec(longName, shortName, takesValue, metavar, help);
        LONG.put(longName, spec);
        if (shortName != null) {
            SHORT.put(shortName, spec);
        }
    }

    static {
        register("help", 'h', false, null, "show this help message and exit");
        register("jvm", 'j', true, "<jvm parameters>", "Set jvm parameters if necessary.");
        register("jobid", null, true, "<job unique id>",
                "Set job unique id when running by Distribute/Local Mode.");
        register("mode", 'm', true, "<job runtime mode>",
                "Set job runtime mode such as: standalone, local, distribute. Default mode is standalone.");
        register("params", 'p', true, "<parameter used in job config>",
                "Set job parameter, eg: -p\"-DtableName=your-table-name\"; "
                        + "multiple: -p\"-DtableName=t -DcolumnName=c\". Use ${tableName} in your job.");
        register("reader", 'r', true, "<reader name>",
                "View job config[reader] template, eg: mysqlreader,streamreader");
        register("writer", 'w', true, "<writer name>",
                "View job config[writer] template, eg: mysqlwriter,streamwriter");
        register("warmup", null, true, "<plugins|all>",
                "Pre-download plugin dependencies without running a job (lite package). "
                        + "Use 'all' or comma-separated plugin names.");
        register("debug", 'd', false, null, "Set to remote debug mode.");
        register("loglevel", null, true, "<log level>",
                "Set log level such as: debug, info, all etc.");
        register("version", 'V', false, null,
                "Print the DataX version and exit, e.g. DATAX-OPENSOURCE-3.0.1");
    }

    private OptionParser() {
    }

    static Options parse(String[] argv) throws BootException {
        Options options = new Options();
        boolean onlyPositional = false;
        for (int i = 0; i < argv.length; i++) {
            String arg = argv[i];
            if (onlyPositional) {
                options.positional.add(arg);
                continue;
            }
            if ("--".equals(arg)) {
                onlyPositional = true;
                continue;
            }
            if (arg.startsWith("--")) {
                i = parseLong(options, argv, i);
                continue;
            }
            if (arg.length() > 1 && arg.charAt(0) == '-' && !NEGATIVE_NUMBER.matcher(arg).matches()) {
                i = parseShort(options, argv, i);
                continue;
            }
            options.positional.add(arg);
        }
        return options;
    }

    private static int parseLong(Options options, String[] argv, int index) throws BootException {
        String arg = argv[index];
        String body = arg.substring(2);
        String name = body;
        String inlineValue = null;
        int eq = body.indexOf('=');
        if (eq >= 0) {
            name = body.substring(0, eq);
            inlineValue = body.substring(eq + 1);
        }
        Spec spec = LONG.get(name);
        if (spec == null) {
            throw new BootException(ExitCode.USAGE, "no such option: --" + name);
        }
        if (!spec.takesValue) {
            if (inlineValue != null) {
                throw new BootException(ExitCode.USAGE, "--" + name + " option does not take a value");
            }
            apply(options, spec, null);
            return index;
        }
        if (inlineValue != null) {
            apply(options, spec, inlineValue);
            return index;
        }
        if (index + 1 >= argv.length) {
            throw new BootException(ExitCode.USAGE, "--" + name + " option requires an argument");
        }
        apply(options, spec, argv[index + 1]);
        return index + 1;
    }

    private static int parseShort(Options options, String[] argv, int index) throws BootException {
        String arg = argv[index];
        for (int pos = 1; pos < arg.length(); pos++) {
            char c = arg.charAt(pos);
            Spec spec = SHORT.get(c);
            if (spec == null) {
                throw new BootException(ExitCode.USAGE, "no such option: -" + c);
            }
            if (!spec.takesValue) {
                apply(options, spec, null);
                continue;
            }
            String rest = arg.substring(pos + 1);
            if (!rest.isEmpty()) {
                apply(options, spec, rest);
                return index;
            }
            if (index + 1 >= argv.length) {
                throw new BootException(ExitCode.USAGE, "-" + c + " option requires an argument");
            }
            apply(options, spec, argv[index + 1]);
            return index + 1;
        }
        return index;
    }

    private static void apply(Options options, Spec spec, String value) {
        String name = spec.longName;
        if ("help".equals(name)) {
            options.help = true;
        } else if ("version".equals(name)) {
            options.version = true;
        } else if ("debug".equals(name)) {
            options.remoteDebug = true;
        } else if ("jvm".equals(name)) {
            options.jvmParameters = value;
        } else if ("jobid".equals(name)) {
            options.jobid = value;
        } else if ("mode".equals(name)) {
            options.mode = value;
        } else if ("params".equals(name)) {
            options.params = value;
        } else if ("reader".equals(name)) {
            options.reader = value;
        } else if ("writer".equals(name)) {
            options.writer = value;
        } else if ("warmup".equals(name)) {
            options.warmup = value;
        } else if ("loglevel".equals(name)) {
            options.loglevel = value;
        }
    }

    static String usage() {
        return "Usage: datax.sh [options] job-url-or-path";
    }

    /** 帮助文本：分组与选项说明沿用 py 的口径（程序名换成 datax.sh）。 */
    static String help() {
        StringBuilder sb = new StringBuilder();
        sb.append(usage()).append("\n\nOptions:\n");
        List<String> head = new ArrayList<String>(Arrays.asList("help", "version"));
        for (String name : head) {
            appendOption(sb, LONG.get(name));
        }
        sb.append("\n  Product Env Options:\n");
        sb.append("    Normal user use these options to set jvm parameters, job runtime mode etc.\n");
        sb.append("    Make sure these options can be used in Product Env.\n\n");
        for (String name : Arrays.asList("jvm", "jobid", "mode", "params", "reader", "writer", "warmup")) {
            appendOption(sb, LONG.get(name));
        }
        sb.append("\n  Develop/Debug Options:\n");
        sb.append("    Developer use these options to trace more details of DataX.\n\n");
        for (String name : Arrays.asList("debug", "loglevel")) {
            appendOption(sb, LONG.get(name));
        }
        sb.append("\n  Windows 用 bin\\datax.bat，参数完全相同；bin/datax.py 仍然保留（需要本机 Python）。\n");
        return sb.toString();
    }

    private static void appendOption(StringBuilder sb, Spec spec) {
        StringBuilder names = new StringBuilder("  ");
        if (spec.shortName != null) {
            names.append('-').append(spec.shortName);
            if (spec.takesValue) {
                names.append(' ').append(spec.metavar);
            }
            names.append(", ");
        } else {
            names.append("    ");
        }
        names.append("--").append(spec.longName);
        if (spec.takesValue) {
            names.append('=').append(spec.metavar);
        }
        sb.append(names).append('\n');
        sb.append("                        ").append(spec.help).append('\n');
    }
}