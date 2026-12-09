package com.alibaba.datax.plugin.writer.doriswriter;

import java.io.IOException;
import java.util.Map;

/**
 * Doris 写入失败异常。
 *
 * <p>携带两类可选信息：</p>
 * <ul>
 *     <li>{@link #getFailedResponse()}：导入接口返回的失败响应体，可为 null；</li>
 *     <li>{@link #needReCreateLabel()}：重试前是否需要更换批次 label。
 *     Stream Load 的 label 进入 ABORTED 等终态后不可复用，
 *     {@link DorisWriterManager} 依据该标记在重试前生成新 label。</li>
 * </ul>
 */
public class DorisWriterException extends IOException {

    private static final long serialVersionUID = 1L;

    private Map<String, Object> response;
    private boolean reCreateLabel;

    public DorisWriterException(String message, Map<String, Object> response) {
        super(message);
        this.response = response;
    }

    public DorisWriterException(String message, boolean reCreateLabel) {
        super(message);
        this.reCreateLabel = reCreateLabel;
    }

    public DorisWriterException(String message, Map<String, Object> response, boolean reCreateLabel) {
        super(message);
        this.response = response;
        this.reCreateLabel = reCreateLabel;
    }

    public Map<String, Object> getFailedResponse() {
        return response;
    }

    public boolean needReCreateLabel() {
        return reCreateLabel;
    }
}