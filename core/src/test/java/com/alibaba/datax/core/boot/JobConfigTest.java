package com.alibaba.datax.core.boot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** job 读取与插件抽取：读不到不掩盖（返回 null / 空列表），报错留给 Engine。 */
class JobConfigTest {

    private static final String JOB = "{\"job\":{\"content\":["
            + "{\"reader\":{\"name\":\"txtfilereader\"},\"writer\":{\"name\":\"streamwriter\"}},"
            + "{\"reader\":{\"name\":\"txtfilereader\"},\"writer\":{\"name\":\"mysqlwriter\"}}"
            + "]}}";

    @Test
    void urlDetection() {
        assertTrue(JobConfig.isUrl("http://host/job.json"));
        assertTrue(JobConfig.isUrl("HTTPS://host/job.json"));
        assertFalse(JobConfig.isUrl("/tmp/job.json"));
        assertFalse(JobConfig.isUrl("file:///tmp/job.json"));
        assertFalse(JobConfig.isUrl(null));
    }

    @Test
    void pluginsAreDedupedInOrder(@TempDir Path dir) throws Exception {
        Path job = dir.resolve("job.json");
        Files.write(job, JOB.getBytes(StandardCharsets.UTF_8));
        List<String[]> plugins = JobConfig.plugins(job.toString());
        assertEquals(3, plugins.size());
        assertEquals("reader/txtfilereader", plugins.get(0)[0] + "/" + plugins.get(0)[1]);
        assertEquals("writer/streamwriter", plugins.get(1)[0] + "/" + plugins.get(1)[1]);
        assertEquals("writer/mysqlwriter", plugins.get(2)[0] + "/" + plugins.get(2)[1]);
    }

    @Test
    void fileUrlPrefixIsStripped(@TempDir Path dir) throws Exception {
        Path job = dir.resolve("job.json");
        Files.write(job, JOB.getBytes(StandardCharsets.UTF_8));
        assertEquals(3, JobConfig.plugins("file://" + job).size());
        assertEquals(job.toString(), JobConfig.resolveJobResource("file://" + job));
    }

    @Test
    void brokenOrMissingConfigIsSilent(@TempDir Path dir) throws Exception {
        Path broken = dir.resolve("broken.json");
        Files.write(broken, "{not json".getBytes(StandardCharsets.UTF_8));
        assertNull(JobConfig.read(broken.toString()));
        assertTrue(JobConfig.plugins(broken.toString()).isEmpty());
        assertTrue(JobConfig.plugins(dir.resolve("missing.json").toString()).isEmpty());
    }

    @Test
    void substitutionHappensBeforeParse(@TempDir Path dir) throws Exception {
        // 替换前不是合法 JSON（channel 是裸占位符），插件名本身也是变量
        Path job = dir.resolve("var.json");
        Files.write(job, ("{\"job\":{\"setting\":{\"speed\":{\"channel\":${ch}}},"
                + "\"content\":[{\"reader\":{\"name\":\"${rd}\"},"
                + "\"writer\":{\"name\":\"streamwriter\"}}]}}")
                .getBytes(StandardCharsets.UTF_8));
        System.setProperty("ch", "1");
        System.setProperty("rd", "txtfilereader");
        try {
            List<String[]> plugins = JobConfig.plugins(job.toString());
            assertEquals(2, plugins.size());
            assertEquals("txtfilereader", plugins.get(0)[1]);
            assertEquals("streamwriter", plugins.get(1)[1]);
        } finally {
            System.clearProperty("ch");
            System.clearProperty("rd");
        }
    }

    @Test
    void unresolvedVariableIsSilent(@TempDir Path dir) throws Exception {
        Path job = dir.resolve("unresolved.json");
        Files.write(job, "{\"job\":{\"content\":[{\"reader\":{\"name\":\"${nope}\"}}]}}"
                .getBytes(StandardCharsets.UTF_8));
        // 占位符保留 → 插件名是字面量，找不到目录由调用方处理，这里不该抛
        assertEquals(1, JobConfig.plugins(job.toString()).size());
        assertEquals("${nope}", JobConfig.plugins(job.toString()).get(0)[1]);
    }

    @Test
    void relativeJobBecomesAbsolute(@TempDir Path dir) throws Exception {
        Path job = dir.resolve("job.json");
        Files.write(job, JOB.getBytes(StandardCharsets.UTF_8));
        String resolved = JobConfig.resolveJobResource(job.toString());
        assertTrue(java.nio.file.Paths.get(resolved).isAbsolute());
    }
}