package com.alibaba.datax.core.boot;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * 迷你 JSON 读写：只够读 job 配置与插件模板、按 python 的格式打印模板。
 *
 * <p>为什么要自己写：本包不能引三方（fastjson 在轻量包里是运行时才下载的），
 * 而 -r/-w 与「按 job 里的 reader/writer 补依赖」都必须解析 JSON。用正则抠名字
 * 遇到嵌套/转义就不可靠，所以做一个小的递归下降解析器。
 *
 * <p>输出对齐 {@code json.dumps(obj, indent=4, sort_keys=True)}（ensure_ascii 默认 True）：
 * 键排序、4 空格缩进、非 ASCII 转 \\uXXXX。这样 -r/-w 的模板与 datax.py 逐字节一致。
 */
final class Json {

    private Json() {
    }

    // ---------------------------------------------------------------- parse

    static Object parse(String text) {
        Parser parser = new Parser(text);
        Object value = parser.value();
        parser.skipSpace();
        if (!parser.eof()) {
            throw parser.error("尾部有多余内容");
        }
        return value;
    }

    private static final class Parser {
        private final String text;
        private int pos;

        Parser(String text) {
            this.text = text;
        }

        boolean eof() {
            return pos >= text.length();
        }

        void skipSpace() {
            while (pos < text.length()) {
                char c = text.charAt(pos);
                if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                    pos++;
                } else {
                    break;
                }
            }
        }

        IllegalArgumentException error(String message) {
            return new IllegalArgumentException("JSON 解析失败（位置 " + pos + "）：" + message);
        }

        char peek() {
            if (eof()) {
                throw error("意外结束");
            }
            return text.charAt(pos);
        }

        void expect(char c) {
            if (eof() || text.charAt(pos) != c) {
                throw error("期望 '" + c + "'");
            }
            pos++;
        }

        Object value() {
            skipSpace();
            char c = peek();
            switch (c) {
                case '{':
                    return object();
                case '[':
                    return array();
                case '"':
                    return string();
                case 't':
                    literal("true", Boolean.TRUE);
                    return Boolean.TRUE;
                case 'f':
                    literal("false", Boolean.FALSE);
                    return Boolean.FALSE;
                case 'n':
                    literal("null", null);
                    return null;
                default:
                    return number();
            }
        }

        private void literal(String word, Object ignored) {
            if (!text.startsWith(word, pos)) {
                throw error("期望 " + word);
            }
            pos += word.length();
        }

        private Map<String, Object> object() {
            expect('{');
            Map<String, Object> map = new LinkedHashMap<String, Object>();
            skipSpace();
            if (peek() == '}') {
                pos++;
                return map;
            }
            while (true) {
                skipSpace();
                String key = string();
                skipSpace();
                expect(':');
                map.put(key, value());
                skipSpace();
                char c = peek();
                pos++;
                if (c == '}') {
                    return map;
                }
                if (c != ',') {
                    throw error("期望 ',' 或 '}'");
                }
            }
        }

        private List<Object> array() {
            expect('[');
            List<Object> list = new ArrayList<Object>();
            skipSpace();
            if (peek() == ']') {
                pos++;
                return list;
            }
            while (true) {
                list.add(value());
                skipSpace();
                char c = peek();
                pos++;
                if (c == ']') {
                    return list;
                }
                if (c != ',') {
                    throw error("期望 ',' 或 ']'");
                }
            }
        }

        private String string() {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (true) {
                if (eof()) {
                    throw error("字符串未闭合");
                }
                char c = text.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c != '\\') {
                    sb.append(c);
                    continue;
                }
                if (eof()) {
                    throw error("转义未闭合");
                }
                char esc = text.charAt(pos++);
                switch (esc) {
                    case '"': sb.append('"'); break;
                    case '\\': sb.append('\\'); break;
                    case '/': sb.append('/'); break;
                    case 'b': sb.append('\b'); break;
                    case 'f': sb.append('\f'); break;
                    case 'n': sb.append('\n'); break;
                    case 'r': sb.append('\r'); break;
                    case 't': sb.append('\t'); break;
                    case 'u':
                        if (pos + 4 > text.length()) {
                            throw error("\\u 转义不完整");
                        }
                        sb.append((char) Integer.parseInt(text.substring(pos, pos + 4), 16));
                        pos += 4;
                        break;
                    default:
                        throw error("非法转义 \\" + esc);
                }
            }
        }

        private Object number() {
            int start = pos;
            if (!eof() && (peek() == '-' || peek() == '+')) {
                pos++;
            }
            boolean floating = false;
            while (!eof()) {
                char c = text.charAt(pos);
                if (c >= '0' && c <= '9') {
                    pos++;
                } else if (c == '.' || c == 'e' || c == 'E' || c == '-' || c == '+') {
                    floating = floating || c == '.' || c == 'e' || c == 'E';
                    pos++;
                } else {
                    break;
                }
            }
            String token = text.substring(start, pos);
            if (token.isEmpty()) {
                throw error("非法取值");
            }
            try {
                if (!floating) {
                    return Long.valueOf(token);
                }
                return Double.valueOf(token);
            } catch (NumberFormatException e) {
                throw error("非法数字 " + token);
            }
        }
    }

    // ---------------------------------------------------------------- write

    /** 对齐 python json.dumps(obj, indent=4, sort_keys=True)。 */
    static String write(Object value) {
        StringBuilder sb = new StringBuilder();
        append(sb, value, 0);
        return sb.toString();
    }

    private static void append(StringBuilder sb, Object value, int depth) {
        if (value == null) {
            sb.append("null");
        } else if (value instanceof String) {
            quote(sb, (String) value);
        } else if (value instanceof Boolean) {
            sb.append(value.toString());
        } else if (value instanceof Double || value instanceof Float) {
            sb.append(formatDouble(((Number) value).doubleValue()));
        } else if (value instanceof Number) {
            sb.append(value.toString());
        } else if (value instanceof Map) {
            appendObject(sb, (Map<?, ?>) value, depth);
        } else if (value instanceof List) {
            appendArray(sb, (List<?>) value, depth);
        } else {
            quote(sb, value.toString());
        }
    }

    private static void appendObject(StringBuilder sb, Map<?, ?> map, int depth) {
        if (map.isEmpty()) {
            sb.append("{}");
            return;
        }
        Map<String, Object> sorted = new TreeMap<String, Object>();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            sorted.put(String.valueOf(entry.getKey()), entry.getValue());
        }
        sb.append("{\n");
        boolean first = true;
        for (Map.Entry<String, Object> entry : sorted.entrySet()) {
            if (!first) {
                sb.append(",\n");
            }
            first = false;
            indent(sb, depth + 1);
            quote(sb, entry.getKey());
            sb.append(": ");
            append(sb, entry.getValue(), depth + 1);
        }
        sb.append('\n');
        indent(sb, depth);
        sb.append('}');
    }

    private static void appendArray(StringBuilder sb, List<?> list, int depth) {
        if (list.isEmpty()) {
            sb.append("[]");
            return;
        }
        sb.append("[\n");
        boolean first = true;
        for (Object item : list) {
            if (!first) {
                sb.append(",\n");
            }
            first = false;
            indent(sb, depth + 1);
            append(sb, item, depth + 1);
        }
        sb.append('\n');
        indent(sb, depth);
        sb.append(']');
    }

    private static void indent(StringBuilder sb, int depth) {
        for (int i = 0; i < depth * 4; i++) {
            sb.append(' ');
        }
    }

    /** python ensure_ascii=True：空格..~ 之外全部转义。 */
    private static void quote(StringBuilder sb, String text) {
        sb.append('"');
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '"': sb.append("\\\""); continue;
                case '\\': sb.append("\\\\"); continue;
                case '\b': sb.append("\\b"); continue;
                case '\f': sb.append("\\f"); continue;
                case '\n': sb.append("\\n"); continue;
                case '\r': sb.append("\\r"); continue;
                case '\t': sb.append("\\t"); continue;
                default:
                    if (c < 0x20 || c > 0x7e) {
                        sb.append("\\u").append(String.format("%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
            }
        }
        sb.append('"');
    }

    /**
     * python 的 float repr：能往返的最短表示，指数 &lt; -4 或 &gt;= 16 时用科学计数法
     * （1e-05 / 1e+16），否则普通小数且至少带一位小数（1.0）。
     */
    private static String formatDouble(double value) {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            return Double.isNaN(value) ? "NaN" : (value > 0 ? "Infinity" : "-Infinity");
        }
        BigDecimal decimal = new BigDecimal(Double.toString(value)).stripTrailingZeros();
        int exponent = decimal.precision() - decimal.scale() - 1;
        if (value != 0.0 && (exponent < -4 || exponent >= 16)) {
            String mantissa = decimal.unscaledValue().toString();
            boolean negative = mantissa.startsWith("-");
            if (negative) {
                mantissa = mantissa.substring(1);
            }
            StringBuilder sb = new StringBuilder();
            if (negative) {
                sb.append('-');
            }
            sb.append(mantissa.charAt(0));
            if (mantissa.length() > 1) {
                sb.append('.').append(mantissa.substring(1));
            }
            sb.append('e').append(exponent >= 0 ? '+' : '-');
            int abs = Math.abs(exponent);
            if (abs < 10) {
                sb.append('0');
            }
            sb.append(abs);
            return sb.toString();
        }
        String plain = decimal.toPlainString();
        return plain.indexOf('.') >= 0 ? plain : plain + ".0";
    }
}