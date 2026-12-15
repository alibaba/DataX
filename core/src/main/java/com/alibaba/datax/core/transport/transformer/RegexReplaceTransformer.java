package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.transformer.Transformer;
import org.apache.commons.lang3.StringUtils;

import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * dx_regex_replace：使用 Java 正则表达式替换字段值中所有匹配内容。
 * 参数为 [columnIndex, pattern, replacement]，等价于 Matcher.replaceAll，
 * replacement 支持 $1、${name} 等捕获组引用。
 */
public class RegexReplaceTransformer extends Transformer {
    private static final int MAX_PATTERN_CACHE_SIZE = 256;
    private final Map<String, Pattern> patternCache = new ConcurrentHashMap<String, Pattern>();

    public RegexReplaceTransformer() {
        setTransformerName("dx_regex_replace");
    }

    @Override
    public void validateParas(Object... paras) {
        parseParams(paras);
    }

    @Override
    public Record evaluate(Record record, Object... paras) {
        Rule rule = parseParams(paras);

        Column column = record.getColumn(rule.columnIndex);
        //如果字段为空，跳过replace处理
        if (column == null || column.getRawData() == null) {
            return record;
        }

        try {
            String originValue = column.asString();
            String newValue = rule.pattern.matcher(originValue).replaceAll(rule.replacement);
            record.setColumn(rule.columnIndex, new StringColumn(newValue));
        } catch (Exception e) {
            throw DataXException.asDataXException(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION, e.getMessage(), e);
        }
        return record;
    }

    private Rule parseParams(Object[] paras) {
        if (paras == null || paras.length != 3) {
            throw DataXException.asDataXException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                    "dx_regex_replace paras must be 3: columnIndex, pattern, replacement");
        }

        int columnIndex;
        String pattern;
        String replacement;
        try {
            columnIndex = (Integer) paras[0];
            pattern = (String) paras[1];
            replacement = (String) paras[2];
            if (StringUtils.isEmpty(pattern)) {
                throw new IllegalArgumentException("pattern can't be null or empty");
            }
            if (replacement == null) {
                throw new IllegalArgumentException("replacement can't be null");
            }
        } catch (Exception e) {
            throw DataXException.asDataXException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                    "paras:" + Arrays.asList(paras) + " => " + e.getMessage());
        }

        try {
            Pattern compiled = getCompiledPattern(pattern);
            return new Rule(columnIndex, compiled, replacement);
        } catch (PatternSyntaxException e) {
            throw DataXException.asDataXException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                    "invalid regex pattern [" + pattern + "]: " + e.getMessage(), e);
        }
    }

    private Pattern getCompiledPattern(String pattern) {
        Pattern cached = patternCache.get(pattern);
        if (cached != null) {
            return cached;
        }

        Pattern compiled = Pattern.compile(pattern);
        if (patternCache.size() >= MAX_PATTERN_CACHE_SIZE) {
            patternCache.clear();
        }
        Pattern existing = patternCache.putIfAbsent(pattern, compiled);
        return existing == null ? compiled : existing;
    }

    private static final class Rule {
        private final int columnIndex;
        private final Pattern pattern;
        private final String replacement;

        private Rule(int columnIndex, Pattern pattern, String replacement) {
            this.columnIndex = columnIndex;
            this.pattern = pattern;
            this.replacement = replacement;
        }
    }
}
