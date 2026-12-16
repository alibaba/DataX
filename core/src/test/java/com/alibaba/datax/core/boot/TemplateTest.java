package com.alibaba.datax.core.boot;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** -r/-w 模板：指引指向 datax.sh，模板缺失时给出与 py 同口径的提示而不是崩掉。 */
class TemplateTest {

    @Test
    void rendersBothTemplates(@TempDir Path home) throws Exception {
        BootHomes.installTemplate(home, "reader", "streamreader");
        BootHomes.installTemplate(home, "writer", "streamwriter");
        String output = Template.render(home, "streamreader", "streamwriter");
        assertTrue(output.contains("bin/datax.sh {JSON_FILE_NAME}.json"), output);
        assertTrue(output.contains("\"reader\""), output);
        assertTrue(output.contains("\"writer\""), output);
        assertTrue(output.contains("\"channel\": \"\""), output);
        // 原样拼接后仍必须是合法 JSON，且字段与插件模板一致
        JSONObject job = JSON.parseObject(output.substring(output.indexOf("\n{\n") + 1));
        JSONObject pair = job.getJSONObject("job").getJSONArray("content").getJSONObject(0);
        assertEquals("streamreader", pair.getJSONObject("reader").getString("name"));
        assertEquals("streamwriter", pair.getJSONObject("writer").getString("name"));
        assertEquals("", job.getJSONObject("job").getJSONObject("setting")
                .getJSONObject("speed").getString("channel"));
    }

    @Test
    void missingTemplateReportsAndKeepsValidJson(@TempDir Path home) {
        String output = Template.render(home, "nosuchreader", "nosuchwriter");
        assertTrue(output.contains("Read reader[nosuchreader] template error"), output);
        assertTrue(output.contains("Read writer[nosuchwriter] template error"), output);
        assertTrue(output.contains("\"reader\": {}"), output);
        assertTrue(output.contains("\"writer\": {}"), output);
    }
}