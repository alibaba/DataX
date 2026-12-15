package com.alibaba.datax.core.util;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.transport.transformer.TransformerErrorCode;
import com.alibaba.datax.core.transport.transformer.TransformerExecution;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * TransformerUtil 把用户的 JSON transformer 配置解析成可执行的 TransformerExecution，
 * 是"配置错误早失败"的关键入口（列下标缺失、未知函数、groovy 重复配置等）。
 */
public class TransformerUtilTest {

    private static Configuration taskConfig(String transformerJson) {
        return Configuration.from("{\"transformer\": " + transformerJson + "}");
    }

    @Test
    @DisplayName("没有 transformer 配置时返回 null")
    public void testNoTransformer() {
        assertNull(TransformerUtil.buildTransformerInfo(Configuration.newDefault()));
        assertNull(TransformerUtil.buildTransformerInfo(taskConfig("[]")));
    }

    @Test
    @DisplayName("内置 transformer 解析出列下标与参数")
    public void testBuildSubstrExecution() {
        List<TransformerExecution> executions = TransformerUtil.buildTransformerInfo(taskConfig(
                "[{\"name\": \"dx_substr\", \"parameter\": {\"columnIndex\": 2, \"paras\": [\"1\", \"3\"]}}]"));
        assertNotNull(executions);
        assertEquals(1, executions.size());

        TransformerExecution execution = executions.get(0);
        assertEquals("dx_substr", execution.getTransformerName());
        assertEquals(Integer.valueOf(2), execution.getColumnIndex());
        // finalParas 约定：第 0 位是列下标，其余是用户参数
        assertArrayEquals(new Object[]{2, "1", "3"}, execution.getFinalParas());
    }

    @Test
    @DisplayName("大小写转换与 3 参数 dx_replace 解析出正确参数")
    public void testBuildCaseAndStringReplaceExecutions() {
        List<TransformerExecution> executions = TransformerUtil.buildTransformerInfo(taskConfig("[" +
                "{\"name\": \"dx_upper_case\", \"parameter\": {\"columnIndex\": 0}}," +
                "{\"name\": \"dx_lower_case\", \"parameter\": {\"columnIndex\": 1}}," +
                "{\"name\": \"dx_replace\", \"parameter\": {\"columnIndex\": 2, \"paras\": [\"datax\", \"DataX\"]}}" +
                "]"));
        assertNotNull(executions);
        assertEquals(3, executions.size());
        assertEquals("dx_upper_case", executions.get(0).getTransformerName());
        assertArrayEquals(new Object[]{0}, executions.get(0).getFinalParas());
        assertEquals("dx_lower_case", executions.get(1).getTransformerName());
        assertArrayEquals(new Object[]{1}, executions.get(1).getFinalParas());
        assertEquals("dx_replace", executions.get(2).getTransformerName());
        assertArrayEquals(new Object[]{2, "datax", "DataX"}, executions.get(2).getFinalParas());
    }

    @Test
    @DisplayName("dx_regex_replace 解析出列下标、pattern 与 replacement")
    public void testBuildRegexReplaceExecution() {
        List<TransformerExecution> executions = TransformerUtil.buildTransformerInfo(taskConfig(
                "[{\"name\": \"dx_regex_replace\", \"parameter\": "
                        + "{\"columnIndex\": 2, \"paras\": [\"(\\\\d+)\", \"<$1>\"]}}]"));
        assertNotNull(executions);
        assertEquals(1, executions.size());
        assertEquals("dx_regex_replace", executions.get(0).getTransformerName());
        assertArrayEquals(new Object[]{2, "(\\d+)", "<$1>"}, executions.get(0).getFinalParas());
    }

    @Test
    @DisplayName("dx_regex_replace 空 pattern 在启动校验时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testRegexReplaceEmptyPatternFailsAtStartup() {
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> TransformerUtil.buildTransformerInfo(taskConfig(
                                "[{\"name\": \"dx_regex_replace\", \"parameter\": "
                                        + "{\"columnIndex\": 0, \"paras\": [\"\", \"x\"]}}]"))).getErrorCode());
    }

    @Test
    @DisplayName("dx_regex_replace 非法正则语法在启动校验时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testRegexReplaceInvalidPatternFailsAtStartup() {
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> TransformerUtil.buildTransformerInfo(taskConfig(
                                "[{\"name\": \"dx_regex_replace\", \"parameter\": "
                                        + "{\"columnIndex\": 0, \"paras\": [\"(\", \"x\"]}}]"))).getErrorCode());
    }

    @Test
    @DisplayName("dx_regex_replace 参数个数不足在启动校验时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testRegexReplaceMissingReplacementFailsAtStartup() {
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> TransformerUtil.buildTransformerInfo(taskConfig(
                                "[{\"name\": \"dx_regex_replace\", \"parameter\": "
                                        + "{\"columnIndex\": 0, \"paras\": [\"(\\\\d+)\"]}}]"))).getErrorCode());
    }

    @Test
    @DisplayName("dx_concat 解析出目标列与拼接模板")
    public void testBuildConcatExecution() {
        List<TransformerExecution> executions = TransformerUtil.buildTransformerInfo(taskConfig(
                "[{\"name\": \"dx_concat\", \"parameter\": "
                        + "{\"columnIndex\": 2, \"paras\": [\"@0\", \"-\", \"@1\"]}}]"));
        assertNotNull(executions);
        assertEquals(1, executions.size());
        assertEquals("dx_concat", executions.get(0).getTransformerName());
        assertArrayEquals(new Object[]{2, "@0", "-", "@1"}, executions.get(0).getFinalParas());
    }

    @Test
    @DisplayName("dx_concat 非法 token 在启动校验时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testConcatInvalidTokenFailsAtStartup() {
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> TransformerUtil.buildTransformerInfo(taskConfig(
                                "[{\"name\": \"dx_concat\", \"parameter\": "
                                        + "{\"columnIndex\": 2, \"paras\": [\"@abc\", \"@1\"]}}]"))).getErrorCode());
    }

    @Test
    @DisplayName("dx_concat 缺少 paras 在启动校验时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testConcatMissingParasFailsAtStartup() {
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> TransformerUtil.buildTransformerInfo(taskConfig(
                                "[{\"name\": \"dx_concat\", \"parameter\": {\"columnIndex\": 2}}]"))).getErrorCode());
    }

    @Test
    @DisplayName("多个 transformer 按配置顺序返回")
    public void testMultipleTransformers() {
        List<TransformerExecution> executions = TransformerUtil.buildTransformerInfo(taskConfig("[" +
                "{\"name\": \"dx_substr\", \"parameter\": {\"columnIndex\": 0, \"paras\": [\"0\", \"1\"]}}," +
                "{\"name\": \"dx_digest\", \"parameter\": {\"columnIndex\": 1, \"paras\": [\"md5\", \"toLowerCase\"]}}" +
                "]"));
        assertEquals(2, executions.size());
        assertEquals("dx_substr", executions.get(0).getTransformerName());
        assertEquals("dx_digest", executions.get(1).getTransformerName());
    }

    @Test
    @DisplayName("缺少 name 报 TRANSFORMER_CONFIGURATION_ERROR")
    public void testMissingName() {
        assertEquals(TransformerErrorCode.TRANSFORMER_CONFIGURATION_ERROR,
                assertThrows(DataXException.class,
                        () -> TransformerUtil.buildTransformerInfo(taskConfig(
                                "[{\"parameter\": {\"columnIndex\": 0}}]"))).getErrorCode());
    }

    @Test
    @DisplayName("不支持的 transformer 报 TRANSFORMER_NOTFOUND_ERROR")
    public void testUnknownTransformer() {
        assertEquals(TransformerErrorCode.TRANSFORMER_NOTFOUND_ERROR,
                assertThrows(DataXException.class,
                        () -> TransformerUtil.buildTransformerInfo(taskConfig(
                                "[{\"name\": \"not_exists\", \"parameter\": {\"columnIndex\": 0}}]")))
                        .getErrorCode());
    }

    @Test
    @DisplayName("缺少 columnIndex 报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testMissingColumnIndex() {
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> TransformerUtil.buildTransformerInfo(taskConfig(
                                "[{\"name\": \"dx_substr\", \"parameter\": {\"paras\": [\"0\", \"1\"]}}]")))
                        .getErrorCode());
    }

    @Test
    @DisplayName("dx_groovy 不允许重复配置")
    public void testGroovyCannotBeInvokedTwice() {
        assertEquals(TransformerErrorCode.TRANSFORMER_CONFIGURATION_ERROR,
                assertThrows(DataXException.class,
                        () -> TransformerUtil.buildTransformerInfo(taskConfig("[" +
                                "{\"name\": \"dx_groovy\", \"parameter\": {\"code\": \"return record\"}}," +
                                "{\"name\": \"dx_groovy\", \"parameter\": {\"code\": \"return record\"}}" +
                                "]"))).getErrorCode());
    }

    @Test
    @DisplayName("dx_groovy 缺少 code 报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testGroovyWithoutCode() {
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> TransformerUtil.buildTransformerInfo(taskConfig(
                                "[{\"name\": \"dx_groovy\", \"parameter\": {}}]"))).getErrorCode());
    }
}