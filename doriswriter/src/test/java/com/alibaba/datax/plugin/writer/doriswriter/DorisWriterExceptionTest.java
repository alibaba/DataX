package com.alibaba.datax.plugin.writer.doriswriter;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * issue #1690：{@code DorisWriterExcetion} 拼写不规范，重命名为 {@link DorisWriterException}，
 * 旧类保留为 {@code @Deprecated} 兼容别名（子类）。
 *
 * <p>这里固化改名必须保持的契约：</p>
 * <ul>
 *   <li>三个构造器的 message / failedResponse / needReCreateLabel 语义与原实现一致；</li>
 *   <li>旧类构造出的异常是新类的实例（instanceof / catch 兼容，重试判断不受影响）；</li>
 *   <li>旧类三个构造器签名与 {@code @Deprecated} 标记保留，源码级调用方不被破坏。</li>
 * </ul>
 */
class DorisWriterExceptionTest {

    @Test
    @DisplayName("规范类名以 Exception 结尾，且仍是 IOException")
    void canonicalNameEndsWithException() {
        assertTrue(DorisWriterException.class.getSimpleName().endsWith("Exception"),
                "自定义异常类名必须以 Exception 结尾");
        assertTrue(IOException.class.isAssignableFrom(DorisWriterException.class));
    }

    @Test
    @DisplayName("(message, response) 构造器：保留失败响应，默认不换 label")
    void messageAndResponseConstructor() {
        Map<String, Object> response = new HashMap<String, Object>();
        response.put("Status", "Fail");
        DorisWriterException e = new DorisWriterException("load failed", response);

        assertEquals("load failed", e.getMessage());
        assertSame(response, e.getFailedResponse());
        assertFalse(e.needReCreateLabel());
        assertTrue(e instanceof IOException);
    }

    @Test
    @DisplayName("(message, reCreateLabel) 构造器：保留换 label 标记，无失败响应")
    void messageAndReCreateLabelConstructor() {
        DorisWriterException e = new DorisWriterException("label aborted", true);

        assertEquals("label aborted", e.getMessage());
        assertTrue(e.needReCreateLabel());
        assertNull(e.getFailedResponse());
    }

    @Test
    @DisplayName("(message, response, reCreateLabel) 构造器：两个字段都保留")
    void messageResponseAndReCreateLabelConstructor() {
        Map<String, Object> response = new HashMap<String, Object>();
        response.put("Message", "label state ABORTED");
        DorisWriterException e = new DorisWriterException("label aborted", response, true);

        assertEquals("label aborted", e.getMessage());
        assertSame(response, e.getFailedResponse());
        assertTrue(e.needReCreateLabel());
    }

    @Test
    @DisplayName("旧类是 @Deprecated 的兼容别名：继承新类，实例可被新类/IOException 捕获")
    @SuppressWarnings("deprecation")
    void deprecatedAliasStaysCompatible() throws Exception {
        assertTrue(DorisWriterExcetion.class.isAnnotationPresent(Deprecated.class),
                "旧类必须保留 @Deprecated 标记");
        assertEquals(DorisWriterException.class, DorisWriterExcetion.class.getSuperclass(),
                "旧类别名必须继承规范命名的新类");

        // 旧类三个构造器签名保持原样（二进制/源码兼容）
        DorisWriterExcetion.class.getConstructor(String.class, Map.class);
        DorisWriterExcetion.class.getConstructor(String.class, boolean.class);
        DorisWriterExcetion.class.getConstructor(String.class, Map.class, boolean.class);

        Map<String, Object> response = new HashMap<String, Object>();
        response.put("Status", "Fail");
        DorisWriterExcetion legacy = new DorisWriterExcetion("legacy", response, true);
        assertTrue(legacy instanceof DorisWriterException,
                "旧类抛出的异常必须能被 catch (DorisWriterException) 捕获");
        assertTrue(legacy instanceof IOException);
        assertEquals("legacy", legacy.getMessage());
        assertSame(response, legacy.getFailedResponse());
        assertTrue(legacy.needReCreateLabel());

        // 另外两个旧构造器同样委托到新类
        assertEquals("m1", new DorisWriterExcetion("m1", response).getMessage());
        assertFalse(new DorisWriterExcetion("m1", response).needReCreateLabel());
        assertTrue(new DorisWriterExcetion("m2", true).needReCreateLabel());
        assertNull(new DorisWriterExcetion("m2", true).getFailedResponse());
    }

    @Test
    @DisplayName("异常可序列化：往返后 message / failedResponse / needReCreateLabel 不丢失")
    void serializationRoundTripKeepsFields() throws Exception {
        Map<String, Object> response = new HashMap<String, Object>();
        response.put("Status", "Fail");
        DorisWriterException original = new DorisWriterException("round trip", response, true);

        java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream();
        try (java.io.ObjectOutputStream out = new java.io.ObjectOutputStream(bytes)) {
            out.writeObject(original);
        }
        DorisWriterException restored;
        try (java.io.ObjectInputStream in = new java.io.ObjectInputStream(
                new java.io.ByteArrayInputStream(bytes.toByteArray()))) {
            restored = (DorisWriterException) in.readObject();
        }

        assertEquals(original.getMessage(), restored.getMessage());
        assertEquals(original.getFailedResponse(), restored.getFailedResponse());
        assertEquals(original.needReCreateLabel(), restored.needReCreateLabel());
    }
}