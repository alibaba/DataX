package com.alibaba.datax.plugin.writer.doriswriter;

import java.util.Map;

/**
 * @deprecated 请改用 {@link DorisWriterException}。本类是其兼容别名（子类），
 * 构造器签名与访问器行为不变，引用旧类名的下游代码（构造、catch、instanceof）
 * 仍可编译和加载。注意 DataX 内部抛出的是新类型 {@link DorisWriterException}，
 * 仅 catch 旧类名的代码块不会捕获它；catch {@link IOException} 不受影响。
 */
@Deprecated
public class DorisWriterExcetion extends DorisWriterException {

    private static final long serialVersionUID = 1L;

    public DorisWriterExcetion(String message, Map<String, Object> response) {
        super(message, response);
    }

    public DorisWriterExcetion(String message, boolean reCreateLabel) {
        super(message, reCreateLabel);
    }

    public DorisWriterExcetion(String message, Map<String, Object> response, boolean reCreateLabel) {
        super(message, response, reCreateLabel);
    }
}
