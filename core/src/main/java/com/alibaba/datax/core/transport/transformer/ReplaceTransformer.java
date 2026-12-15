package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.transformer.Transformer;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;

import java.util.Arrays;

/**
 * no comments.
 * Created by liqiang on 16/3/4.
 */
public class ReplaceTransformer extends Transformer {
    public ReplaceTransformer() {
        setTransformerName("dx_replace");
    }

    @Override
    public Record evaluate(Record record, Object... paras) {
        int paramLength = paras.length;

        if (paramLength == 4) {
            return replaceByIndex(record, paras);
        } else if (paramLength == 3) {
            return replaceByString(record, paras);
        } else {
            throw DataXException.asDataXException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                    "dx_replace paras must be 3 or 4, current: " + paramLength);
        }
    }

    /**
     * 按字符串查找替换：把字段值中所有 searchString 替换为 replaceString。
     */
    private Record replaceByString(Record record, Object[] paras) {
        int columnIndex;
        String searchString;
        String replaceString;
        try {
            columnIndex = (Integer) paras[0];
            searchString = (String) paras[1];
            Validate.notNull(searchString, "paras[1]: searchString can't be null");
            replaceString = (String) paras[2];
            Validate.notNull(replaceString, "paras[2]: replaceString can't be null");
        } catch (Exception e) {
            throw DataXException.asDataXException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                    "paras:" + Arrays.asList(paras) + " => " + e.getMessage());
        }

        Column column = record.getColumn(columnIndex);
        //如果字段为空，跳过replace处理
        if (column == null || column.getRawData() == null) {
            return record;
        }

        String newValue = StringUtils.replace(column.asString(), searchString, replaceString);
        record.setColumn(columnIndex, new StringColumn(newValue));

        return record;
    }

    /**
     * 按位置替换：从 startIndex 开始，替换 length 个字符为 replaceString。
     */
    private Record replaceByIndex(Record record, Object[] paras) {
        int columnIndex;
        int startIndex;
        int length;
        String replaceString;
        try {
            columnIndex = (Integer) paras[0];
            startIndex = Integer.valueOf((String) paras[1]);
            length = Integer.valueOf((String) paras[2]);
            replaceString = (String) paras[3];
        } catch (Exception e) {
            throw DataXException.asDataXException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                    "paras:" + Arrays.asList(paras) + " => " + e.getMessage());
        }

        Column column = record.getColumn(columnIndex);

        try {
            String oriValue = column.asString();

            //如果字段为空，跳过replace处理
            if (oriValue == null) {
                return record;
            }
            String newValue;
            if (startIndex > oriValue.length()) {
                throw new RuntimeException(String.format("dx_replace startIndex(%s) out of range(%s)", startIndex, oriValue.length()));
            }
            // length 可能被配置成 Integer.MAX_VALUE，必须在 long 域内相加，
            // 否则 startIndex + length 会溢出为负数，导致下标非法。
            int endIndex = (int) Math.min((long) startIndex + length, oriValue.length());
            newValue = oriValue.substring(0, startIndex) + replaceString + oriValue.substring(endIndex, oriValue.length());

            record.setColumn(columnIndex, new StringColumn(newValue));

        } catch (Exception e) {
            throw DataXException.asDataXException(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION, e.getMessage(), e);
        }
        return record;
    }
}
