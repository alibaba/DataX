package com.alibaba.datax.plugin.writer.osswriter;

import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.aliyun.oss.OSSClient;
import com.aliyun.oss.model.CompleteMultipartUploadRequest;
import com.aliyun.oss.model.CompleteMultipartUploadResult;
import com.aliyun.oss.model.InitiateMultipartUploadRequest;
import com.aliyun.oss.model.InitiateMultipartUploadResult;
import com.aliyun.oss.model.PartETag;
import com.aliyun.oss.model.UploadPartRequest;
import com.aliyun.oss.model.UploadPartResult;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * OssWriter jsonl 写出测试（mock OSSClient，不访问真实 OSS）。
 *
 * <p>重点：jsonl 的 header 是 JSON key 名不是数据行——多 object 轮转路径与
 * singleObject 路径的任何位置都不能把 header 当记录写出；
 * 类型化输出 / null / 块边界行完整性。</p>
 */
@DisplayName("OssWriter jsonl 写出测试")
class OssWriterJsonlTest {

    private static Configuration jsonlConfig(String object) {
        Configuration conf = Configuration.newDefault();
        conf.set(Key.BUCKET, "test-bucket");
        conf.set(Key.OBJECT, object);
        conf.set(com.alibaba.datax.plugin.unstructuredstorage.writer.Key.FILE_FORMAT, "jsonl");
        conf.set(com.alibaba.datax.plugin.unstructuredstorage.writer.Key.HEADER,
                Arrays.asList("id", "name", "score", "enabled", "ts"));
        conf.set(com.alibaba.datax.plugin.unstructuredstorage.writer.Key.WRITE_MODE, "append");
        conf.set(com.alibaba.datax.plugin.unstructuredstorage.writer.Key.ENCODING, "UTF-8");
        conf.set(Key.BLOCK_SIZE_IN_MB, 10L);
        return conf;
    }

    private static void setTaskField(OssWriter.Task task, String name, Object value) throws Exception {
        Field field = OssWriter.Task.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(task, value);
    }

    /** 构造一个走多 object 半结构化写路径的 Task，OSS 交互全部 mock。 */
    private static OssWriter.Task newTask(Configuration conf, OSSClient client) throws Exception {
        OssWriter.Task task = new OssWriter.Task();
        task.setPluginJobConf(conf);
        task.setTaskPluginCollector(TestCollectors.noDirty());
        setTaskField(task, "writerSliceConfig", conf);
        setTaskField(task, "ossClient", client);
        setTaskField(task, "bucket", conf.getString(Key.BUCKET));
        setTaskField(task, "object", conf.getString(Key.OBJECT));
        setTaskField(task, "fileFormat", "jsonl");
        setTaskField(task, "header", conf.getList(
                com.alibaba.datax.plugin.unstructuredstorage.writer.Key.HEADER, String.class));
        setTaskField(task, "encoding", "UTF-8");
        setTaskField(task, "nullFormat", null);
        setTaskField(task, "dateParse", null);
        setTaskField(task, "byteEncoding", null);
        setTaskField(task, "maxFileSize", 100L);
        setTaskField(task, "suffix", "");
        setTaskField(task, "encrypt", Boolean.FALSE);
        setTaskField(task, "blockSizeInByte", 10L * 1024 * 1024);
        setTaskField(task, "isBinaryFile", Boolean.FALSE);
        setTaskField(task, "objectDir", "");
        setTaskField(task, "syncMode", "");
        setTaskField(task, "parentPathLength", 0);
        setTaskField(task, "useHdfsWriterProxy", false);
        setTaskField(task, "writeSingleObject", false);
        setTaskField(task, "partition", new ArrayList<String>());
        setTaskField(task, "generateEmptyFile", true);
        setTaskField(task, "ossWriterProxy", new OssWriterProxy(conf, client));
        return task;
    }

    private static OSSClient mockClient() throws Exception {
        OSSClient client = mock(OSSClient.class);
        InitiateMultipartUploadResult initResult = new InitiateMultipartUploadResult();
        initResult.setUploadId("upload-1");
        when(client.initiateMultipartUpload(any(InitiateMultipartUploadRequest.class))).thenReturn(initResult);
        UploadPartResult partResult = new UploadPartResult();
        partResult.setPartNumber(1);
        partResult.setETag("etag-1");
        when(client.uploadPart(any(UploadPartRequest.class))).thenReturn(partResult);
        CompleteMultipartUploadResult completeResult = new CompleteMultipartUploadResult();
        completeResult.setETag("final-etag");
        when(client.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenReturn(completeResult);
        return client;
    }

    /** 收集所有 uploadPart 的字节内容拼成完整对象内容。 */
    private static String uploadedContent(OSSClient client) throws Exception {
        ArgumentCaptor<UploadPartRequest> captor = ArgumentCaptor.forClass(UploadPartRequest.class);
        verify(client, atLeastOnce()).uploadPart(captor.capture());
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (UploadPartRequest request : captor.getAllValues()) {
            byte[] buffer = new byte[8192];
            int n;
            while ((n = request.getInputStream().read(buffer)) > 0) {
                out.write(buffer, 0, n);
            }
        }
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("多 object 路径：jsonl 不写 header 行；一行一 JSON，类型化输出，null 写 JSON null")
    void multiObjectJsonlNoHeaderLine() throws Exception {
        Configuration conf = jsonlConfig("dir/data");
        OSSClient client = mockClient();
        OssWriter.Task task = newTask(conf, client);

        List<Record> records = Arrays.asList(
                TestRecords.typedRow(1L, "张三", 95.5d, true, "2024-01-15"),
                TestRecords.typedRow(2L, null, 87.25d, false, "2024-02-20"));
        task.startWrite(TestRecords.receiver(records));

        String content = uploadedContent(client);
        String[] lines = content.split("\n");
        assertEquals(2, lines.length, "jsonl 应只有数据行，没有 header 行，实际: " + content);
        assertFalse(content.contains("\"id\",\"name\""), "header 不能被当数据行写出");

        JSONObject first = JSON.parseObject(lines[0]);
        assertEquals(Arrays.asList("id", "name", "score", "enabled", "ts"), new ArrayList<String>(first.keySet()));
        assertTrue(lines[0].contains("\"id\":1"), lines[0]);
        assertTrue(lines[0].contains("\"enabled\":true"), lines[0]);
        JSONObject second = JSON.parseObject(lines[1]);
        assertTrue(second.containsKey("name"));
        assertEquals(null, second.get("name"));
    }

    @Test
    @DisplayName("多 object 路径：空数据源不上传任何内容（含 header 行）")
    void emptySourceNoHeaderLine() throws Exception {
        Configuration conf = jsonlConfig("dir/empty");
        OSSClient client = mockClient();
        OssWriter.Task task = newTask(conf, client);

        task.startWrite(TestRecords.receiver(new ArrayList<Record>()));

        // 空数据源：只 initiate，不 uploadPart（header 不能被当数据行写出）
        verify(client, org.mockito.Mockito.never()).uploadPart(any(UploadPartRequest.class));
    }

    @Test
    @DisplayName("块边界：跨块上传不截断 JSON 行（块切分在整行写完后判断）")
    void blockBoundaryKeepsLinesIntact() throws Exception {
        Configuration conf = jsonlConfig("dir/blocks");
        OSSClient client = mockClient();
        OssWriter.Task task = newTask(conf, client);
        // 块大小压到 200 字节，迫使多条记录跨块
        setTaskField(task, "blockSizeInByte", 200L);

        List<Record> records = new ArrayList<Record>();
        for (int i = 0; i < 20; i++) {
            records.add(TestRecords.typedRow((long) i, "name-" + i, i + 0.5d, i % 2 == 0, "2024-01-15"));
        }
        task.startWrite(TestRecords.receiver(records));

        String content = uploadedContent(client);
        String[] lines = content.split("\n");
        assertEquals(20, lines.length, "每行必须是完整 JSON，实际行数: " + lines.length);
        for (String line : lines) {
            JSONObject obj = JSON.parseObject(line); // 截断的行会 parse 失败
            assertEquals(5, obj.size());
        }
    }

    @Test
    @DisplayName("csv 回归：多 object 路径 header 行照常写出（jsonl 跳过不影响 csv）")
    void csvStillWritesHeaderLine() throws Exception {
        Configuration conf = jsonlConfig("dir/csv");
        conf.set(com.alibaba.datax.plugin.unstructuredstorage.writer.Key.FILE_FORMAT, "csv");
        conf.set(com.alibaba.datax.plugin.unstructuredstorage.writer.Key.FIELD_DELIMITER, ",");
        OSSClient client = mockClient();
        OssWriter.Task task = newTask(conf, client);
        setTaskField(task, "fileFormat", "csv");

        task.startWrite(TestRecords.receiver(Arrays.asList(
                TestRecords.typedRow(1L, "a", 1.0d, true, "2024-01-15"))));

        String content = uploadedContent(client);
        assertTrue(content.startsWith("id,name,score,enabled,ts"), "csv 应保留 header 行: " + content);
    }
}