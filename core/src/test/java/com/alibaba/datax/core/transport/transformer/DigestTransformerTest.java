package com.alibaba.datax.core.transport.transformer;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * dx_digest：对列值做 md5/sha1 摘要，并统一大小写，属于最常见的脱敏手段之一。
 */
public class DigestTransformerTest {

    private final DigestTransformer transformer = new DigestTransformer();

    private DefaultRecord recordWith(String value) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn(value));
        return record;
    }

    @Test
    @DisplayName("转换器名称固定为 dx_digest")
    public void testTransformerName() {
        assertEquals("dx_digest", transformer.getTransformerName());
    }

    @Test
    @DisplayName("md5 摘要并转小写")
    public void testMd5LowerCase() {
        Record record = recordWith("datax");
        transformer.evaluate(record, 0, "md5", "toLowerCase");
        String digest = record.getColumn(0).asString();
        assertEquals(32, digest.length());
        assertTrue(digest.matches("[0-9a-f]{32}"), "md5 should be lower-case hex, but was " + digest);
    }

    @Test
    @DisplayName("sha1 摘要并转大写")
    public void testSha1UpperCase() {
        Record record = recordWith("datax");
        transformer.evaluate(record, 0, "sha1", "toUpperCase");
        String digest = record.getColumn(0).asString();
        assertEquals(40, digest.length());
        assertEquals(digest.toUpperCase(), digest);
    }

    @Test
    @DisplayName("null 值按空字符串做摘要")
    public void testNullValue() {
        Record record = new DefaultRecord();
        record.addColumn(new StringColumn((String) null));
        transformer.evaluate(record, 0, "md5", "toLowerCase");
        // md5("") = d41d8cd98f00b204e9800998ecf8427e
        assertEquals("d41d8cd98f00b204e9800998ecf8427e", record.getColumn(0).asString());
    }

    @Test
    @DisplayName("摘要算法非法时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testIllegalDigestType() {
        Record record = recordWith("datax");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "sha256", "toLowerCase")).getErrorCode());
    }

    @Test
    @DisplayName("大小写类型非法时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testIllegalCharType() {
        Record record = recordWith("datax");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "md5", "raw")).getErrorCode());
    }

    @Test
    @DisplayName("参数个数非法时报 TRANSFORMER_ILLEGAL_PARAMETER")
    public void testIllegalParameterCount() {
        Record record = recordWith("datax");
        assertEquals(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                assertThrows(DataXException.class,
                        () -> transformer.evaluate(record, 0, "md5")).getErrorCode());
    }
}