package com.alibaba.datax.core.boot;

import com.alibaba.datax.common.util.StrUtil;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLConnection;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * 读 job 配置并抽出用到的插件；读不到/解析不了返回 null，报错留给 Engine。
 *
 * <p>只在作业路径调用：此时 prepare 已补齐引擎 lib，fastjson2 与 common 可用。
 * 离线路径（--version/--help/-r,-w/--warmup）不得引用本类。
 *
 * <p>解析前先做变量替换，与 Engine 的 Configuration.from 同序：job 里可能有
 * "channel": ${n} 这类替换前不合法 JSON 的写法，插件名本身也可能是变量。
 */
final class JobConfig {

    private static final Pattern URL_PATTERN = Pattern.compile("^https?://");
    private static final int TIMEOUT_MS = 30000;

    private JobConfig() {
    }

    static boolean isUrl(String path) {
        return path != null && URL_PATTERN.matcher(path.toLowerCase(Locale.ROOT)).find();
    }

    static JSONObject read(String jobResource) {
        try {
            String text = isUrl(jobResource)
                    ? fetch(jobResource)
                    : new String(Files.readAllBytes(Paths.get(stripFileScheme(jobResource))),
                            StandardCharsets.UTF_8);
            if (!text.isEmpty() && text.charAt(0) == '\ufeff') {
                text = text.substring(1);
            }
            // 与 Configuration.from 一致：先字符串替换，再解析
            return JSON.parseObject(StrUtil.replaceVariable(text));
        } catch (Exception any) {
            return null;
        }
    }

    private static String fetch(String url) throws Exception {
        URLConnection connection = new URL(url).openConnection();
        connection.setConnectTimeout(TIMEOUT_MS);
        connection.setReadTimeout(TIMEOUT_MS);
        try (InputStream in = connection.getInputStream()) {
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            byte[] chunk = new byte[8192];
            int read;
            while ((read = in.read(chunk)) != -1) {
                buffer.write(chunk, 0, read);
            }
            return new String(buffer.toByteArray(), StandardCharsets.UTF_8);
        } finally {
            if (connection instanceof HttpURLConnection) {
                ((HttpURLConnection) connection).disconnect();
            }
        }
    }

    /** job 里用到的 (reader|writer, 插件名)，按出现顺序去重。 */
    static List<String[]> plugins(String jobResource) {
        List<String[]> result = new ArrayList<String[]>();
        JSONObject config = read(jobResource);
        if (config == null) {
            return result;
        }
        JSONObject job = config.getJSONObject("job");
        JSONArray content = job == null ? null : job.getJSONArray("content");
        if (content == null) {
            return result;
        }
        Set<String> seen = new LinkedHashSet<String>();
        for (int i = 0; i < content.size(); i++) {
            JSONObject pair = content.getJSONObject(i);
            if (pair == null) {
                continue;
            }
            for (String type : new String[]{"reader", "writer"}) {
                JSONObject plugin = pair.getJSONObject(type);
                String name = plugin == null ? null : plugin.getString("name");
                if (name != null && !name.isEmpty() && seen.add(type + "/" + name)) {
                    result.add(new String[]{type, name});
                }
            }
        }
        return result;
    }

    static String resolveJobResource(String jobResource) {
        if (isUrl(jobResource)) {
            return jobResource;
        }
        // 先剥 file:// 再转路径：Paths.get("file:///a") 是相对路径，剥在后面等于没剥
        return Paths.get(stripFileScheme(jobResource)).toAbsolutePath().normalize().toString();
    }

    private static String stripFileScheme(String path) {
        return path.toLowerCase(Locale.ROOT).startsWith("file://")
                ? path.substring("file://".length()) : path;
    }
}