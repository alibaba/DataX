package com.alibaba.datax.core.boot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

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