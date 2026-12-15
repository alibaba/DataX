package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.util.LimitLogger;
import com.alibaba.datax.transformer.Transformer;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

public abstract class AbstractStringTransformer extends Transformer {
    private final Logger logger = LoggerFactory.getLogger(AbstractStringTransformer.class);

    public AbstractStringTransformer(String transformerName) {
        setTransformerName(transformerName);
    }

    @Override
    public Record evaluate(Record record, Object... paras) {
        validateParams(paras);

        int columnIndex = (int) paras[0];

        Column column = record.getColumn(columnIndex);
        // 检查是不是存在值
        boolean isNull = (column == null || column.getRawData() == null);
        if (!isNull) {
            if (column instanceof StringColumn) {
                String originString = column.asString();
                String newString = evaluateColumn(originString, paras);
                if (!StringUtils.equals(originString, newString)) {
                    LimitLogger.limit(getTransformerName() + columnIndex + "_replaced", TimeUnit.MINUTES.toMillis(5),
                            () -> logger.info("{} : column index {} replace from [{}] to [{}]",
                                    getTransformerName(), columnIndex, originString, newString));
                    record.setColumn(columnIndex, new StringColumn(newString));
                }
            } else {
                LimitLogger.limit(getTransformerName() + columnIndex + "_not_string", TimeUnit.MINUTES.toMillis(5),
                        () -> logger.warn("{} : column index {} expect StringColumn, but {}",
                                getTransformerName(), columnIndex, column.getClass()));
            }
        }

        return record;
    }

    /**
     * 配置校验
     */
    protected abstract void validateParams(Object... paras);

    /**
     * 对值做处理，返回结果为新值
     */
    protected abstract String evaluateColumn(String originString, Object[] paras);
}
