package com.alibaba.datax.core.boot;

import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * -r/-w 生成 job 配置模板，对齐 datax.py 的 generateJobConfigTemplate。
 *
 * <p>JSON 部分与 py 逐字节一致（键排序 + 4 空格缩进 + ensure_ascii，见 {@link Json}）。
 * 唯一有意的差异：中间那行「保存成 json 后怎么跑」的提示改成 bin/datax.sh
 * （py 里印的是 python datax.py，各自保留自己的入口）。
 */
final class Template {

    private static final Charset UTF8 = Charset.forName("UTF-8");

    private Template() {
    }

    static String render(Path home, String reader, String writer) {
        StringBuilder sb = new StringBuilder();
        sb.append("Please refer to the ").append(reader).append(" document:\n")
                .append("     https://github.com/alibaba/DataX/blob/master/")
                .append(reader).append("/doc/").append(reader).append(".md \n").append('\n');
        sb.append("Please refer to the ").append(writer).append(" document:\n")
                .append("     https://github.com/alibaba/DataX/blob/master/")
                .append(writer).append("/doc/").append(writer).append(".md \n ").append('\n');
        sb.append("Please save the following configuration as a json file and  use\n")
                .append("     {DATAX_HOME}/bin/datax.sh {JSON_FILE_NAME}.json \n")
                .append("to run the job.\n").append('\n');

        Path readerTemplate = JobConfig.pluginDir(home, "reader", reader)
                .resolve("plugin_job_template.json");
        Path writerTemplate = JobConfig.pluginDir(home, "writer", writer)
                .resolve("plugin_job_template.json");

        Object readerNode = readTemplate(readerTemplate);
        if (readerNode == null) {
            sb.append("Read reader[").append(reader)
                    .append("] template error: can't find file ").append(readerTemplate).append('\n');
            readerNode = new LinkedHashMap<String, Object>();
        }
        Object writerNode = readTemplate(writerTemplate);
        if (writerNode == null) {
            sb.append("Read writer[").append(writer)
                    .append("] template error: : can't find file ").append(writerTemplate).append('\n');
            writerNode = new LinkedHashMap<String, Object>();
        }

        Map<String, Object> pair = new LinkedHashMap<String, Object>();
        pair.put("reader", readerNode);
        pair.put("writer", writerNode);
        List<Object> content = new ArrayList<Object>();
        content.add(pair);
        Map<String, Object> speed = new LinkedHashMap<String, Object>();
        speed.put("channel", "");
        Map<String, Object> setting = new LinkedHashMap<String, Object>();
        setting.put("speed", speed);
        Map<String, Object> job = new LinkedHashMap<String, Object>();
        job.put("setting", setting);
        job.put("content", content);
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        root.put("job", job);

        sb.append(Json.write(root)).append('\n');
        return sb.toString();
    }

    private static Object readTemplate(Path path) {
        try {
            return Json.parse(new String(Files.readAllBytes(path), UTF8));
        } catch (Exception any) {
            return null;
        }
    }
}