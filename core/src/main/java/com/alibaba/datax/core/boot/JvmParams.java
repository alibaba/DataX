package com.alibaba.datax.core.boot;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** -p 参数切分与日志文件名清洗。 */
final class JvmParams {

    /** JVM 参数起始：行首或空白后的 "-" 加一个字母（-1 这种负数不算）。 */
    private static final Pattern START = Pattern.compile("(?:(?<=\\s)|^)(-[A-Za-z])");

    private JvmParams() {
    }

    /** value 保留到下一个 JVM 参数之前：空格与单引号原样不动，否则 -p"-Dk=a b" 会被切碎。 */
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

    /** job 路径末 20 个字符，'\' '/' '.' 换成 '_'（Windows 反斜杠会让 logback 写错文件名）。 */
    static String logFileName(String jobResource) {
        String tail = jobResource.length() <= 20
                ? jobResource
                : jobResource.substring(jobResource.length() - 20);
        return tail.replaceAll("[\\\\/.:?*\"<>|]", "_");
    }
}