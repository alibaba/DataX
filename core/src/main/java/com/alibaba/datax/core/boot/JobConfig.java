package com.alibaba.datax.core.boot;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLConnection;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * 读 job 配置并抽出用到的插件，对齐 datax.py 的 readJobConfig / ensurePluginDependencies。
 *
 * <p>读不到/解析不了一律返回 null：真正的报错留给 Engine，这里不掩盖（与 py 一致）。
 * URL 用 JDK 的 HttpURLConnection，不引 curl/wget。
 */
final class JobConfig {

    private static final Pattern URL_PATTERN = Pattern.compile("^http[s]?://\\S+\\w*");
    private static final Charset UTF8 = Charset.forName("UTF-8");
    private static final int TIMEOUT_MS = 30000;

    private JobConfig() {
    }

    static boolean isUrl(String path) {
        return path != null && URL_PATTERN.matcher(path.toLowerCase()).find();
    }

    /** 返回 job 的根对象；失败返回 null。 */
    @SuppressWarnings("unchecked")
    static Map<String, Object> read(String jobResource) {
        try {
            String text;
            if (isUrl(jobResource)) {
                text = fetch(jobResource);
            } else {
                String path = jobResource;
                if (path.toLowerCase().startsWith("file://")) {
                    path = path.substring("file://".length());
                }
                text = new String(Files.readAllBytes(Paths.get(path)), UTF8);
            }
            Object parsed = Json.parse(text);
            return parsed instanceof Map ? (Map<String, Object>) parsed : null;
        } catch (Exception any) {
            return null;
        }
    }

    private static String fetch(String url) throws Exception {
        URLConnection connection = new URL(url).openConnection();
        connection.setConnectTimeout(TIMEOUT_MS);
        connection.setReadTimeout(TIMEOUT_MS);
        InputStream in = connection.getInputStream();
        try {
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            byte[] chunk = new byte[8192];
            int read;
            while ((read = in.read(chunk)) != -1) {
                buffer.write(chunk, 0, read);
            }
            return new String(buffer.toByteArray(), UTF8);
        } finally {
            in.close();
            if (connection instanceof HttpURLConnection) {
                ((HttpURLConnection) connection).disconnect();
            }
        }
    }

    /**
     * job 里用到的 (reader|writer, 插件名)，按出现顺序去重。
     * 配置读不到就返回空列表（py 里 ensurePluginDependencies 直接 return）。
     */
    @SuppressWarnings("unchecked")
    static List<String[]> plugins(String jobResource) {
        List<String[]> result = new ArrayList<String[]>();
        Map<String, Object> config = read(jobResource);
        if (config == null) {
            return result;
        }
        Object jobNode = config.get("job");
        if (!(jobNode instanceof Map)) {
            return result;
        }
        Object content = ((Map<String, Object>) jobNode).get("content");
        if (!(content instanceof List)) {
            return result;
        }
        Set<String> seen = new LinkedHashSet<String>();
        for (Object item : (List<Object>) content) {
            if (!(item instanceof Map)) {
                continue;
            }
            Map<String, Object> pair = (Map<String, Object>) item;
            for (String type : new String[]{"reader", "writer"}) {
                Object plugin = pair.get(type);
                if (!(plugin instanceof Map)) {
                    continue;
                }
                Object name = ((Map<String, Object>) plugin).get("name");
                if (!(name instanceof String) || ((String) name).isEmpty()) {
                    continue;
                }
                if (seen.add(type + "/" + name)) {
                    result.add(new String[]{type, (String) name});
                }
            }
        }
        return result;
    }

    /** 供 EngineLauncher 用：非 URL 时转绝对路径并剥掉 file:// 前缀。 */
    static String resolveJobResource(String jobResource) {
        if (isUrl(jobResource)) {
            return jobResource;
        }
        String absolute = Paths.get(jobResource).toAbsolutePath().normalize().toString();
        if (absolute.toLowerCase().startsWith("file://")) {
            absolute = absolute.substring("file://".length());
        }
        return absolute;
    }

    static Path pluginDir(Path home, String type, String name) {
        return home.resolve("plugin").resolve(type).resolve(name);
    }
}