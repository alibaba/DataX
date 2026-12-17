package com.alibaba.datax.core.boot;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * 参数解析：支持 -p"-Dk=v" 粘连、--params=...、短选项合写 -dV、-- 终止。
 *
 * <p>不支持长选项缩写：脚本只认全名，接受缩写会让 -j 的堆参数静默丢失。
 */
final class OptionParser {

    /** 这类 token 当位置参数，不当选项。 */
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
        final java.util.function.BiConsumer<Options, String> setter;

        Spec(String longName, Character shortName, boolean takesValue, String metavar,
             String help, java.util.function.BiConsumer<Options, String> setter) {
            this.longName = longName;
            this.shortName = shortName;
            this.takesValue = takesValue;
            this.metavar = metavar;
            this.help = help;
            this.setter = setter;
        }
    }

    private static void register(String longName, Character shortName, boolean takesValue,
                                 String metavar, String help,
                                 java.util.function.BiConsumer<Options, String> setter) {
        Spec spec = new Spec(longName, shortName, takesValue, metavar, help, setter);
        LONG.put(longName, spec);
        if (shortName != null) {
            SHORT.put(shortName, spec);
        }
    }

    static {
        register("help", 'h', false, null, "show this help message and exit",
                (o, v) -> o.help = true);
        register("jvm", 'j', true, "<jvm parameters>", "Set jvm parameters if necessary.",
                (o, v) -> o.jvmParameters = append(o.jvmParameters, v));
        register("jobid", null, true, "<job unique id>",
                "Set job unique id when running by Distribute/Local Mode.",
                (o, v) -> o.jobid = v);
        register("mode", 'm', true, "<job runtime mode>",
                "Set job runtime mode such as: standalone, local, distribute. Default mode is standalone.",
                (o, v) -> o.mode = v);
        register("params", 'p', true, "<parameter used in job config>",
                "Set job parameter, eg: -p\"-DtableName=your-table-name\"; "
                        + "multiple: -p\"-DtableName=t -DcolumnName=c\". Use ${tableName} in your job.",
                (o, v) -> o.params = append(o.params, v));
        register("reader", 'r', true, "<reader name>",
                "View job config[reader] template, eg: mysqlreader,streamreader",
                (o, v) -> o.reader = v);
        register("writer", 'w', true, "<writer name>",
                "View job config[writer] template, eg: mysqlwriter,streamwriter",
                (o, v) -> o.writer = v);
        register("warmup", null, true, "<plugins|all>",
                "Pre-download plugin dependencies without running a job (lite package). "
                        + "Use 'all' or comma-separated plugin names.",
                (o, v) -> o.warmup = v);
        register("debug", 'd', false, null, "Set to remote debug mode.",
                (o, v) -> o.remoteDebug = true);
        register("loglevel", null, true, "<log level>",
                "Set log level such as: debug, info, all etc.",
                (o, v) -> o.loglevel = v);
        register("version", 'V', false, null,
                "Print the DataX version and exit, e.g. DATAX-OPENSOURCE-3.0.1",
                (o, v) -> o.version = true);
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
        spec.setter.accept(options, value);
    }

    /** -p / -j 可以重复给，按出现顺序拼接。 */
    private static String append(String current, String value) {
        return current == null ? value : current + " " + value;
    }

    static String usage() {
        return "Usage: datax.sh [options] job-url-or-path";
    }

    /** 帮助文本：通用选项在前，其余按 Product Env / Develop-Debug 分组。 */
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
        sb.append("\n  Windows 用 bin\\datax.bat；也可用 bin/datax.py（需本机 Python 2/3）。三个入口的参数相同。\n");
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