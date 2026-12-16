package com.alibaba.datax.core.boot;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/** --warmup：预下载引擎与插件依赖，不跑作业。 */
final class Warmup {

    private Warmup() {
    }

    static boolean run(Path home, String spec) {
        long start = System.nanoTime();
        if (!Deps.ensureEngine(home)) {
            return false;
        }
        List<String> missing = new ArrayList<String>();
        List<String[]> targets = targets(home, spec, missing);
        if (targets.isEmpty()) {
            System.out.println("[DataX] 没有需要下载的插件依赖");
            return missing.isEmpty();
        }
        int ok = 0;
        int skipped = 0;
        List<String> failed = new ArrayList<String>();
        for (String[] target : targets) {
            Path dir = Platform.pluginDir(home, target[0], target[1]);
            if (!Files.isRegularFile(dir.resolve("deps-pom.xml"))) {
                System.out.println("[DataX] " + target[0] + "/" + target[1] + " 无第三方依赖，跳过");
                skipped++;
                continue;
            }
            if (Deps.ensurePlugin(home, target[0], target[1])) {
                ok++;
            } else {
                failed.add(target[0] + "/" + target[1]);
            }
        }
        System.out.println("[DataX] warmup 完成：成功 " + ok + " / 跳过 " + skipped
                + " / 失败 " + failed.size()
                + String.format(Locale.ROOT, " (%.1fs)", (System.nanoTime() - start) / 1e9));
        if (!failed.isEmpty()) {
            System.err.println("[DataX] 错误：以下插件依赖下载失败：" + String.join(", ", failed));
            return false;
        }
        // 名字拼错不该静默成功
        return missing.isEmpty();
    }

    private static List<String[]> targets(Path home, String spec, List<String> missing) {
        List<String[]> targets = new ArrayList<String[]>();
        if ("all".equals(spec.trim().toLowerCase(java.util.Locale.ROOT))) {
            for (String type : new String[]{"reader", "writer"}) {
                Path base = home.resolve("plugin").resolve(type);
                java.io.File[] children = base.toFile().listFiles();
                if (children == null) {
                    continue;
                }
                List<String> names = new ArrayList<String>();
                for (java.io.File child : children) {
                    if (child.isDirectory()) {
                        names.add(child.getName());
                    }
                }
                Collections.sort(names);
                for (String name : names) {
                    if (Files.isRegularFile(base.resolve(name).resolve("deps-pom.xml"))) {
                        targets.add(new String[]{type, name});
                    }
                }
            }
            return targets;
        }
        for (String raw : spec.split(",")) {
            String name = raw.trim();
            if (name.isEmpty()) {
                continue;
            }
            boolean found = false;
            for (String type : new String[]{"reader", "writer"}) {
                if (Files.isDirectory(Platform.pluginDir(home, type, name))) {
                    targets.add(new String[]{type, name});
                    found = true;
                }
            }
            if (!found) {
                System.err.println("[DataX] 找不到插件：" + name);
                missing.add(name);
            }
        }
        return targets;
    }
}
