package com.alibaba.datax.plugin.unstructuredstorage.reader.json;

import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.*;

/**
 * JsonReaderImpl 单元测试
 */
public class JsonReaderImplTest {

    @Test
    public void testReadSingleObject() throws Exception {
        String json = "{\"id\": 1, \"name\": \"test\", \"value\": 100}";
        InputStream inputStream = new ByteArrayInputStream(json.getBytes("UTF-8"));

        List<JsonColumnEntry> columns = Arrays.asList(
                createColumn("id", "$.id"),
                createColumn("name", "$.name"),
                createColumn("value", "$.value")
        );

        JsonReaderImpl jsonReader = new JsonReaderImpl(inputStream, columns);

        String[] record = jsonReader.readOneRecord();
        assertNotNull(record);
        assertEquals(3, record.length);
        assertEquals("1", record[0]);
        assertEquals("test", record[1]);
        assertEquals("100", record[2]);

        // Second read should return null
        assertNull(jsonReader.readOneRecord());

        jsonReader.close();
    }

    @Test
    public void testReadRootArray() throws Exception {
        // $[*].name 在根数组上展开为两行
        String json = "[{\"name\": \"a\"}, {\"name\": \"b\"}]";
        InputStream inputStream = new ByteArrayInputStream(json.getBytes("UTF-8"));

        List<JsonColumnEntry> columns = Collections.singletonList(
                createColumn("name", "$[*].name")
        );

        JsonReaderImpl jsonReader = new JsonReaderImpl(inputStream, columns);

        // 展开后第一行
        String[] record1 = jsonReader.readOneRecord();
        assertNotNull(record1);
        assertEquals(1, record1.length);
        assertEquals("a", record1[0]);

        // 展开后第二行
        String[] record2 = jsonReader.readOneRecord();
        assertNotNull(record2);
        assertEquals(1, record2.length);
        assertEquals("b", record2[0]);

        // 无更多行
        assertNull(jsonReader.readOneRecord());

        jsonReader.close();
    }

    @Test
    public void testReadNestedObject() throws Exception {
        String json = "{\"user\": {\"profile\": {\"name\": \"Alice\"}}}";
        InputStream inputStream = new ByteArrayInputStream(json.getBytes("UTF-8"));

        List<JsonColumnEntry> columns = Collections.singletonList(
                createColumn("name", "$.user.profile.name")
        );

        JsonReaderImpl jsonReader = new JsonReaderImpl(inputStream, columns);

        String[] record = jsonReader.readOneRecord();
        assertNotNull(record);
        assertEquals("Alice", record[0]);

        jsonReader.close();
    }

    @Test
    public void testReadEmptyFile() throws Exception {
        String json = "";
        InputStream inputStream = new ByteArrayInputStream(json.getBytes("UTF-8"));

        JsonReaderImpl jsonReader = new JsonReaderImpl(inputStream, null);

        assertNull(jsonReader.readOneRecord());

        jsonReader.close();
    }

    @Test
    public void testReadWithNoColumnConfig() throws Exception {
        String json = "{\"id\": 1, \"name\": \"test\"}";
        InputStream inputStream = new ByteArrayInputStream(json.getBytes("UTF-8"));

        JsonReaderImpl jsonReader = new JsonReaderImpl(inputStream, null);

        String[] record = jsonReader.readOneRecord();
        assertNotNull(record);
        assertEquals(1, record.length);
        assertEquals(json, record[0]);

        jsonReader.close();
    }

    @Test
    public void testReadRootArrayWithDollarIdPath() throws Exception {
        // $.id 在根数组上应该返回 null（根是数组不是对象）
        String json = "[{\"id\":1},{\"id\":2}]";
        InputStream inputStream = new ByteArrayInputStream(json.getBytes("UTF-8"));

        List<JsonColumnEntry> columns = Collections.singletonList(
                createColumn("id", "$.id")
        );

        JsonReaderImpl jsonReader = new JsonReaderImpl(inputStream, columns);

        String[] record = jsonReader.readOneRecord();
        assertNotNull(record);
        assertEquals(1, record.length);
        assertNull(record[0]);

        jsonReader.close();
    }

    @Test
    public void testReadRootArrayWithWildcardPath() throws Exception {
        // $[*].id 在根数组上展开为两行
        String json = "[{\"id\":1},{\"id\":2}]";
        InputStream inputStream = new ByteArrayInputStream(json.getBytes("UTF-8"));

        List<JsonColumnEntry> columns = Collections.singletonList(
                createColumn("id", "$[*].id")
        );

        JsonReaderImpl jsonReader = new JsonReaderImpl(inputStream, columns);

        // 展开后第一行
        String[] record1 = jsonReader.readOneRecord();
        assertNotNull(record1);
        assertEquals(1, record1.length);
        assertEquals("1", record1[0]);

        // 展开后第二行
        String[] record2 = jsonReader.readOneRecord();
        assertNotNull(record2);
        assertEquals(1, record2.length);
        assertEquals("2", record2[0]);

        // 无更多行
        assertNull(jsonReader.readOneRecord());

        jsonReader.close();
    }

    private JsonColumnEntry createColumn(String name, String jsonPath) {
        JsonColumnEntry entry = new JsonColumnEntry();
        entry.setName(name);
        entry.setJsonPath(jsonPath);
        entry.init();
        return entry;
    }
}
