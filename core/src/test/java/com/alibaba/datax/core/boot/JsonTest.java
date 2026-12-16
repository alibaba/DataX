package com.alibaba.datax.core.boot;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * 迷你 JSON 的输出必须与 python json.dumps(indent=4, sort_keys=True) 逐字节一致，
 * 否则 -r/-w 的模板会与 datax.py 漂移。本机有 python 时直接对拍。
 */
class JsonTest {

    @Test
    void parsesNestedStructures() {
        Object parsed = Json.parse("{\"a\":[1,2.5,true,null,{\"b\":\"c\"}],\"d\":{}}");
        assertTrue(parsed instanceof Map);
        Map<?, ?> map = (Map<?, ?>) parsed;
        assertTrue(map.get("a") instanceof List);
        assertEquals(5, ((List<?>) map.get("a")).size());
        assertEquals(1L, ((List<?>) map.get("a")).get(0));
        assertEquals(2.5, ((List<?>) map.get("a")).get(1));
    }

    @Test
    void rejectsMalformed() {
        for (String bad : Arrays.asList("{", "{\"a\":}", "[1,]", "nope", "{\"a\":1}x")) {
            try {
                Json.parse(bad);
                throw new AssertionError("应当解析失败: " + bad);
            } catch (IllegalArgumentException expected) {
                // 预期
            }
        }
    }

    @Test
    void emptyContainersAreInline() {
        assertEquals("{}", Json.write(Json.parse("{}")));
        assertEquals("[]", Json.write(Json.parse("[]")));
    }

    @Test
    void matchesPythonDumps() throws Exception {
        String python = BootHomes.pythonCommand();
        assumeTrue(python != null, "本机没有 python，跳过与 json.dumps 的对拍");
        List<String> samples = Arrays.asList(
                "{\"job\":{\"setting\":{\"speed\":{\"channel\":\"\"}},\"content\":[{\"reader\":{},\"writer\":{}}]}}",
                "{\"b\":1,\"a\":\"中文\\t制表\",\"c\":[1,2,{\"z\":null,\"y\":false}]}",
                "{\"f\":1.0,\"g\":0.0001,\"h\":1e16,\"i\":123.456,\"j\":-0.5}",
                "{\"empty\":{},\"list\":[],\"s\":\"quote\\\"back\\\\slash\"}",
                "{\"unicode\":\"\\u4e2d\\u6587\",\"emoji\":\"\\ud83d\\ude00\"}");
        for (String sample : samples) {
            assertEquals(pythonDumps(python, sample), Json.write(Json.parse(sample)),
                    "与 python 输出不一致: " + sample);
        }
    }

    private String pythonDumps(String python, String json) throws Exception {
        Path script = Files.createTempFile("dumps", ".py");
        Files.write(script, ("import json,sys\n"
                + "data = json.loads(sys.stdin.read())\n"
                + "sys.stdout.write(json.dumps(data, indent=4, sort_keys=True))\n")
                .getBytes(StandardCharsets.UTF_8));
        try {
            ProcessBuilder builder = new ProcessBuilder(python, script.toString())
                    .redirectErrorStream(true);
            Process process = builder.start();
            process.getOutputStream().write(json.getBytes(StandardCharsets.UTF_8));
            process.getOutputStream().close();
            String output = BootHomes.readAll(process.getInputStream());
            assertTrue(process.waitFor(60, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(0, process.exitValue(), output);
            return output;
        } finally {
            Files.deleteIfExists(script);
        }
    }
}