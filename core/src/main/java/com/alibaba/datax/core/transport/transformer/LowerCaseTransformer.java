package com.alibaba.datax.core.transport.transformer;

import org.apache.commons.lang3.StringUtils;

public class LowerCaseTransformer extends AbstractStringTransformer {

    public LowerCaseTransformer() {
        super("dx_lower_case");
    }

    @Override
    protected void validateParams(Object... paras) {
        int paramCnt = (paras == null ? 0 : paras.length);
        if (paramCnt != 1) {
            throw new IllegalArgumentException(getTransformerName() + " Transformer paras must be 1, current " + paramCnt);
        }
    }

    @Override
    protected String evaluateColumn(String originString, Object[] paras) {
        return StringUtils.lowerCase(originString);
    }
}
