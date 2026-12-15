package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.transformer.Transformer;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * dx_concat：按模板拼接字段值，结果写入目标列。
 * 参数为 [columnIndex, token1, token2, ...]，其中 @N 表示引用第 N 列，
 * @@ 表示字面量 @，其他 token 按字面量拼接。
 */
public class ConcatTransformer extends Transformer {
    private static final int MAX_TEMPLATE_CACHE_SIZE = 1024;
    // finalParas 数组由同一个 TransformerExecution 在每条记录上复用，按数组对象缓存解析结果
    private final Map<Object, ConcatRule> templateCache = new ConcurrentHashMap<Object, ConcatRule>();

    public ConcatTransformer() {
        setTransformerName("dx_concat");
    }

    @Override
    public void validateParas(Object... paras) {
        parseParams(paras);
    }

    @Override
    public Record evaluate(Record record, Object... paras) {
        ConcatRule rule = parseParams(paras);
        int columnNumber = record.getColumnNumber();

        if (rule.targetColumnIndex >= columnNumber) {
            throw DataXException.asDataXException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                    String.format("columnIndex[%s] out of bound[%s]. name=%s",
                            rule.targetColumnIndex, columnNumber, getTransformerName()));
        }

        try {
            StringBuilder result = new StringBuilder();
            for (Token token : rule.tokens) {
                if (token.columnReference) {
                    if (token.columnIndex >= columnNumber) {
                        throw DataXException.asDataXException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                                String.format("dx_concat source columnIndex[%s] out of bound[%s]",
                                        token.columnIndex, columnNumber));
                    }
                    Column column = record.getColumn(token.columnIndex);
                    //字段为空时按空字符串参与拼接
                    if (column != null && column.getRawData() != null) {
                        result.append(column.asString());
                    }
                } else {
                    result.append(token.literal);
                }
            }
            record.setColumn(rule.targetColumnIndex, new StringColumn(result.toString()));
        } catch (DataXException e) {
            throw e;
        } catch (Exception e) {
            throw DataXException.asDataXException(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION, e.getMessage(), e);
        }
        return record;
    }

    private ConcatRule parseParams(Object[] paras) {
        if (paras == null || paras.length < 2) {
            throw DataXException.asDataXException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                    "dx_concat paras must be at least 2: columnIndex, token...");
        }

        ConcatRule cached = templateCache.get(paras);
        if (cached != null) {
            return cached;
        }

        ConcatRule parsed;
        try {
            int targetColumnIndex = (Integer) paras[0];
            if (targetColumnIndex < 0) {
                throw new IllegalArgumentException("columnIndex can't be negative");
            }

            List<Token> tokens = new ArrayList<Token>(paras.length - 1);
            for (int i = 1; i < paras.length; i++) {
                Object rawToken = paras[i];
                if (!(rawToken instanceof String)) {
                    throw new IllegalArgumentException("token[" + (i - 1) + "] must be a string");
                }
                tokens.add(parseToken((String) rawToken));
            }
            parsed = new ConcatRule(targetColumnIndex, tokens);
        } catch (Exception e) {
            throw DataXException.asDataXException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                    "paras:" + Arrays.asList(paras) + " => " + e.getMessage());
        }

        if (templateCache.size() >= MAX_TEMPLATE_CACHE_SIZE) {
            templateCache.clear();
        }
        ConcatRule existing = templateCache.putIfAbsent(paras, parsed);
        return existing == null ? parsed : existing;
    }

    private Token parseToken(String token) {
        if (token == null) {
            throw new IllegalArgumentException("token can't be null");
        }
        if (token.startsWith("@@")) {
            return Token.literal(token.substring(1));
        }
        if (token.startsWith("@")) {
            String digits = token.substring(1);
            if (digits.isEmpty()) {
                throw new IllegalArgumentException("invalid column reference token [" + token + "]");
            }
            for (int i = 0; i < digits.length(); i++) {
                char c = digits.charAt(i);
                if (c < '0' || c > '9') {
                    throw new IllegalArgumentException("invalid column reference token [" + token + "]");
                }
            }
            try {
                return Token.column(Integer.parseInt(digits));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("column index out of range in token [" + token + "]");
            }
        }
        return Token.literal(token);
    }

    private static final class ConcatRule {
        private final int targetColumnIndex;
        private final List<Token> tokens;

        private ConcatRule(int targetColumnIndex, List<Token> tokens) {
            this.targetColumnIndex = targetColumnIndex;
            this.tokens = tokens;
        }
    }

    private static final class Token {
        private final boolean columnReference;
        private final int columnIndex;
        private final String literal;

        private Token(boolean columnReference, int columnIndex, String literal) {
            this.columnReference = columnReference;
            this.columnIndex = columnIndex;
            this.literal = literal;
        }

        private static Token column(int columnIndex) {
            return new Token(true, columnIndex, null);
        }

        private static Token literal(String literal) {
            return new Token(false, -1, literal);
        }
    }
}
