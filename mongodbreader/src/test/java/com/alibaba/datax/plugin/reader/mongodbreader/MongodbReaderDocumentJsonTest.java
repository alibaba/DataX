package com.alibaba.datax.plugin.reader.mongodbreader;

import com.mongodb.BasicDBObject;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 锁定「嵌套文档下发形态」的行为。
 *
 * <p>背景：读端历史实现是 {@code tempCol.toString()}。两个可能的实现类输出差异很大：
 * <ul>
 *   <li>{@code org.bson.Document#toString()} → {@code Document{{a=1}}}，不是合法 JSON</li>
 *   <li>{@code com.mongodb.BasicDBObject#toString()} → {@code { "a" : 1 }}，是合法 JSON</li>
 * </ul>
 * 同一个字段到底走哪条，取决于驱动运行时返回哪个实现类（{@code MongoDBReader} 里
 * {@code MongoCollection} 缺少泛型时会返回 BasicDBObject）。这让下游无法依赖。
 *
 * <p>现在统一走 {@code toJson()}，两种实现都输出扩展 JSON，写端的
 * {@code com.mongodb.util.JSON.parse} 才能稳定解析。
 */
public class MongodbReaderDocumentJsonTest {

    private static String invokeDocValueToJson(Object value) throws Exception {
        MongoDBReader.Task task = new MongoDBReader.Task();
        Method m = MongoDBReader.Task.class.getDeclaredMethod("docValueToJson", Object.class);
        m.setAccessible(true);
        return (String) m.invoke(task, value);
    }

    @Test
    @DisplayName("org.bson.Document 下发的必须是合法 JSON，而不是 Document{{...}}")
    public void testDocumentGoesOutAsJson() throws Exception {
        Document meta = new Document("city", "SH").append("level", 3);

        String out = invokeDocValueToJson(meta);

        assertTrue(!out.startsWith("Document{{"), "不应再出现 Document{{ 形态，实际为: " + out);
        // 能被 Document.parse 解析回来，说明是合法扩展 JSON
        Document parsed = Document.parse(out);
        assertEquals("SH", parsed.getString("city"));
        assertEquals(3, ((Number) parsed.get("level")).intValue());
    }

    @Test
    @DisplayName("BasicDBObject 与 Document 输出一致（都被 normalize 成 JSON）")
    public void testBasicDBObjectMatchesDocument() throws Exception {
        String fromDocument = invokeDocValueToJson(new Document("city", "SH").append("level", 3));
        String fromBasic = invokeDocValueToJson(new BasicDBObject("city", "SH").append("level", 3));

        assertEquals(Document.parse(fromDocument), Document.parse(fromBasic),
                "两种实现类应归一到同一形态");
        assertEquals("SH", Document.parse(fromBasic).getString("city"));
    }

    @Test
    @DisplayName("非文档值保持原有 toString 行为，不影响标量字段")
    public void testNonDocumentFallsBackToToString() throws Exception {
        assertEquals("abc", invokeDocValueToJson("abc"));
        assertEquals("123", invokeDocValueToJson(123));
    }
}