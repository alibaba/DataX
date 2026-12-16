package com.alibaba.datax.core.boot;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** -p 参数切分与日志文件名清洗，逐条对齐 datax.py。 */
final class JvmParams {

    /**
     * 一个 JVM 参数的起始位置：行首或空白之后，"-" 加一个字母。
     * 这样 -Xmx1g / -Dkey=value 会被识别成新参数，而 -1（负数）不会。
     */
    private static final Pattern START = Pattern.compile("(?:(?<=\\s)|^)(-[A-Za-z])");

    private JvmParams() {
    }

    /**
     * 把 -p 传入的参数串切成一个个 JVM 参数。
     *
     * <p>-D&lt;key&gt;=&lt;value&gt; 的 value 一直保留到下一个 JVM 参数之前，因此 value 里的
     * 空格、单引号原样保留（issue #1851：拼字符串交给 shell 会把 SQL 的单引号吃掉）。
     */
    static List<String> split(String params) {
        List<String> result = new ArrayList<String>();
        if (params == null) {
            return result;
        }
        String text = params.trim();
        if (text.isEmpty()) {
            return result;
        }
        List<Integer> starts = new ArrayList<Integer>();
        Matcher matcher = START.matcher(text);
        while (matcher.find()) {
            starts.add(matcher.start());
        }
        if (starts.isEmpty()) {
            result.add(text);
            return result;
        }
        if (starts.get(0) > 0) {
            result.add(text.substring(0, starts.get(0)).trim());
        }
        for (int i = 0; i < starts.size(); i++) {
            int start = starts.get(i);
            int end = i + 1 < starts.size() ? starts.get(i + 1) : text.length();
            result.add(text.substring(start, end).trim());
        }
        return result;
    }

    /**
     * -Dlog.file.name 的取值：job 路径末 20 个字符，把 '\' '/' '.' 换成 '_'。
     * Windows 上路径是反斜杠，只替换 '/' 会让日志名里残留 '\'（logback 会写错文件名）。
     */
    static String logFileName(String jobResource) {
        String tail = jobResource.length() <= 20
                ? jobResource
                : jobResource.substring(jobResource.length() - 20);
        return tail.replace('\\', '_').replace('/', '_').replace('.', '_');
    }
}