package com.alibaba.datax.plugin.unstructuredstorage.reader.json;

import org.junit.Assert;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import com.alibaba.datax.plugin.unstructuredstorage.reader.UnstructuredReader;

public class JSONLReaderImplTest {

    @Test
    public void testReadOneRecord() throws Exception {
        InputStream inputStream = JSONLReaderImplTest.class.getClassLoader().getResourceAsStream("jsonl/jsonl1.jsonl");
        BufferedReader bufferedReader = new BufferedReader(new InputStreamReader(inputStream, "UTF-8"), 1024);
        UnstructuredReader jsonlReader = new JsonlReaderImpl(bufferedReader);
        String[] row = jsonlReader.readOneRecord();
        List<String> result = new ArrayList<>();
        while (row != null) {
            Assert.assertTrue(row.length == 1);
            result.add(row[0]);
            row = jsonlReader.readOneRecord();
        }

        Assert.assertTrue(result.size() == 3);

        Assert.assertEquals(
            "{\"id\": \"d46b1e516521fd7dc36\", \"type\": \"text\", \"text\": \"2018 年年度报告 \\r\\n公司代码：900年度股东大会审议。\"}",
            result.get(0));

        Assert.assertEquals(
            "{\"id\": \"469441c01e8e79f43a6\", \"type\": \"text\", \"text\": \"前瞻性陈述的风险声明 \\r\\n√  \\r\\n本年度报告涉及未来计划等前目录 .\"}",
            result.get(1));

        Assert.assertEquals(
            "{\"id\": \"43c443225d9d9ad3b55\", \"type\": \"text\", \"text\": \"41 第十二节 \\r\\n备查文件目录.\\r\\n2018 年年度报告 stock.\"}",
            result.get(2));
    }

    @Test
    public void testReadWithColumnConfig() throws Exception {
        String jsonl = "{\"id\": 1, \"name\": \"Alice\"}\n" +
                "{\"id\": 2, \"name\": \"Bob\"}\n";
        BufferedReader reader = new BufferedReader(new StringReader(jsonl));

        List<JsonColumnEntry> columns = Arrays.asList(
                createColumn("id", "$.id"),
                createColumn("name", "$.name")
        );

        JsonlReaderImpl jsonlReader = new JsonlReaderImpl(reader, columns);

        // Read first line
        String[] record1 = jsonlReader.readOneRecord();
        Assert.assertNotNull(record1);
        Assert.assertEquals(2, record1.length);
        Assert.assertEquals("1", record1[0]);
        Assert.assertEquals("Alice", record1[1]);

        // Read second line
        String[] record2 = jsonlReader.readOneRecord();
        Assert.assertNotNull(record2);
        Assert.assertEquals("2", record2[0]);
        Assert.assertEquals("Bob", record2[1]);

        // End of file
        Assert.assertNull(jsonlReader.readOneRecord());

        jsonlReader.close();
    }

    @Test
    public void testReadWithEmptyLines() throws Exception {
        String jsonl = "{\"id\": 1}\n\n\n{\"id\": 2}\n";
        BufferedReader reader = new BufferedReader(new StringReader(jsonl));

        List<JsonColumnEntry> columns = Collections.singletonList(
                createColumn("id", "$.id")
        );

        JsonlReaderImpl jsonlReader = new JsonlReaderImpl(reader, columns);

        // Read first valid line
        String[] record1 = jsonlReader.readOneRecord();
        Assert.assertNotNull(record1);
        Assert.assertEquals("1", record1[0]);

        // Read second valid line (empty lines should be skipped)
        String[] record2 = jsonlReader.readOneRecord();
        Assert.assertNotNull(record2);
        Assert.assertEquals("2", record2[0]);

        // End of file
        Assert.assertNull(jsonlReader.readOneRecord());

        jsonlReader.close();
    }

    @Test
    public void testReadWithArrayExpansion() throws Exception {
        // JSONL 每行含 JSONArray 字段，展开为多行
        String jsonl = "{\"id\": 1, \"items\": [{\"x\": \"a\"}, {\"x\": \"b\"}]}\n"
                + "{\"id\": 2, \"items\": [{\"x\": \"c\"}]}\n";
        BufferedReader reader = new BufferedReader(new StringReader(jsonl));

        List<JsonColumnEntry> columns = Arrays.asList(
                createColumn("id", "$.id"),
                createColumn("x", "$.items[*].x")
        );

        JsonlReaderImpl jsonlReader = new JsonlReaderImpl(reader, columns);

        // Line 1 expands to 2 rows
        Assert.assertArrayEquals(new String[]{"1", "a"}, jsonlReader.readOneRecord());
        Assert.assertArrayEquals(new String[]{"1", "b"}, jsonlReader.readOneRecord());

        // Line 2 expands to 1 row
        Assert.assertArrayEquals(new String[]{"2", "c"}, jsonlReader.readOneRecord());

        Assert.assertNull(jsonlReader.readOneRecord());
        jsonlReader.close();
    }

    @Test
    public void testReadWithEmptyLinesAndArrayExpansion() throws Exception {
        // JSONL 中间有空行，含 JSONArray 展开
        String jsonl = "{\"id\": 1, \"items\": [{\"x\": \"a\"}, {\"x\": \"b\"}]}\n"
                + "\n"
                + "{\"id\": 2, \"items\": [{\"x\": \"c\"}]}\n"
                + "\n"
                + "\n"
                + "{\"id\": 3, \"name\": \"no-items\"}\n";
        BufferedReader reader = new BufferedReader(new StringReader(jsonl));

        List<JsonColumnEntry> columns = Arrays.asList(
                createColumn("id", "$.id"),
                createColumn("x", "$.items[*].x")
        );

        JsonlReaderImpl jsonlReader = new JsonlReaderImpl(reader, columns);

        // Line 1 expands to 2 rows
        Assert.assertArrayEquals(new String[]{"1", "a"}, jsonlReader.readOneRecord());
        Assert.assertArrayEquals(new String[]{"1", "b"}, jsonlReader.readOneRecord());

        // Line 2 expands to 1 row
        Assert.assertArrayEquals(new String[]{"2", "c"}, jsonlReader.readOneRecord());

        // Line 3: no items array, x is null
        Assert.assertArrayEquals(new String[]{"3", null}, jsonlReader.readOneRecord());

        Assert.assertNull(jsonlReader.readOneRecord());
        jsonlReader.close();
    }

    private JsonColumnEntry createColumn(String name, String jsonPath) {
        JsonColumnEntry entry = new JsonColumnEntry();
        entry.setName(name);
        entry.setJsonPath(jsonPath);
        entry.init();
        return entry;
    }

}