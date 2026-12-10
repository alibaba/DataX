package com.alibaba.datax.plugin.writer.osswriter;

import java.lang.reflect.Field;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.alibaba.datax.common.util.Configuration;
import com.aliyun.oss.OSSClient;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * 针对 issue #1629：多 object 写模式的 split 不再全桶 listObjects。
 *
 * 改动后 doSplitForWriteMultiObject 只依赖 object 配置 + 本次作业内的本地去重，
 * 生成 object__&lt;UUID&gt; 形式的对象名，不访问 OSS。用例通过反射注入最小字段后
 * 走公开的 split()，全程不访问真实 OSS。
 */
class OssWriterSplitTest {

    private static final String BUCKET = "test-bucket";
    private static final String OBJECT = "dir/data";

    private static Configuration config() {
        Configuration conf = Configuration.newDefault();
        conf.set(Key.BUCKET, BUCKET);
        conf.set(Key.OBJECT, OBJECT);
        return conf;
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field field = OssWriter.Job.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static Object getField(Object target, String name) throws Exception {
        Field field = OssWriter.Job.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    /** 构造一个走经典多文件写路径的 Job：非 hdfs 代理、非对等拷贝、非单 object。 */
    private static OssWriter.Job newMultiObjectJob(Configuration conf) throws Exception {
        OssWriter.Job job = new OssWriter.Job();
        setField(job, "writerSliceConfig", conf);
        setField(job, "useHdfsWriterProxy", false);
        setField(job, "isBinaryFile", Boolean.FALSE);
        setField(job, "syncMode", "");
        setField(job, "writeSingleObject", false);
        return job;
    }

    @Test
    void splitGeneratesUniquePrefixedNamesWithoutOssClient() throws Exception {
        OssWriter.Job job = newMultiObjectJob(config());
        // 故意不注入 ossClient：若 split 仍调用 listObjects 会直接 NPE。
        int n = 5;
        List<Configuration> splits = job.split(n);

        assertEquals(n, splits.size());
        Set<String> names = new HashSet<String>();
        for (Configuration slice : splits) {
            String name = slice.getString(Key.OBJECT);
            assertTrue(name.startsWith(OBJECT + "__"),
                    "object name should keep the configured prefix: " + name);
            names.add(name);
        }
        assertEquals(n, names.size(), "generated object names must be unique within a job");
        assertNull(getField(job, "ossClient"), "split must not require an OSS client");
    }

    @Test
    void splitDoesNotInteractWithOssClient() throws Exception {
        OssWriter.Job job = newMultiObjectJob(config());
        OSSClient client = mock(OSSClient.class);
        setField(job, "ossClient", client);

        List<Configuration> splits = job.split(3);

        assertEquals(3, splits.size());
        // 关键回归断言：split 全程不与 OSS 客户端交互（全桶 listObjects 已移除）。
        verifyNoInteractions(client);
    }

    @Test
    void splitKeepsNamesUniqueForLargeChannelCount() throws Exception {
        OssWriter.Job job = newMultiObjectJob(config());
        int n = 2000;
        List<Configuration> splits = job.split(n);

        assertEquals(n, splits.size());
        Set<String> names = new HashSet<String>();
        for (Configuration slice : splits) {
            names.add(slice.getString(Key.OBJECT));
        }
        assertEquals(n, names.size(), "local dedup must keep all generated names unique");
    }
}