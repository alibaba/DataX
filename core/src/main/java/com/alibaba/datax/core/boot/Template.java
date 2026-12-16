package com.alibaba.datax.core.boot;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * -r/-w 生成 job 模板：把插件模板原文嵌进骨架。
 *
 * <p>离线路径，不解析 JSON（轻量包首跑时 fastjson2 还没下载）。
 */
final class Template {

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

        String readerText = template(sb, home, "reader", reader);
        String writerText = template(sb, home, "writer", writer);
        sb.append("{\n    \"job\": {\n        \"content\": [\n            {\n")
                .append("                \"reader\": ").append(embed(readerText)).append(",\n")
                .append("                \"writer\": ").append(embed(writerText)).append("\n")
                .append("            }\n        ],\n")
                .append("        \"setting\": {\n            \"speed\": {\n")
                .append("                \"channel\": \"\"\n            }\n        }\n    }\n}\n");
        return sb.toString();
    }

    private static String template(StringBuilder sb, Path home, String type, String name) {
        Path path = Platform.pluginDir(home, type, name).resolve("plugin_job_template.json");
        try {
            return new String(Files.readAllBytes(path), StandardCharsets.UTF_8).trim();
        } catch (Exception any) {
            sb.append("Read ").append(type).append('[').append(name)
                    .append("] template error: can't find file ").append(path).append('\n');
            return "{}";
        }
    }

    /** 首行接在 "reader": 后面，其余行保留模板自身的相对缩进，整体右移一层。 */
    private static String embed(String text) {
        String[] lines = text.split("\n", -1);
        StringBuilder sb = new StringBuilder(lines[0].trim());
        for (int i = 1; i < lines.length; i++) {
            String line = lines[i].replace("\r", "");
            if (line.trim().isEmpty()) {
                continue;
            }
            sb.append('\n').append("                ").append(line);
        }
        return sb.toString();
    }
}