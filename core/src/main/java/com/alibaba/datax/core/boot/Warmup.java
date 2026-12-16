package com.alibaba.datax.core.boot;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * --warmup：预下载依赖（引擎 lib + 插件），不跑作业。对齐 datax.py 的 warmupPlugins。
 *
 * <p>输出文案与 py 逐字节一致——release.yml 的护栏在 grep
 * 「warmup 完成：成功 N，跳过 M，失败 K」等串，改文案等于把护栏改瞎。
 */
final class Warmup {

    private Warmup() {
    }

    static boolean run(Path home, String spec) {
        if (!Deps.ensureEngine(home)) {
            return false;
        }
        List<String[]> targets = new ArrayList<String[]>();
        if ("all".equals(spec.trim().toLowerCase())) {
            for (String type : new String[]{"reader", "writer"}) {
                Path base = home.resolve("plugin").resolve(type);
                if (!Files.isDirectory(base)) {
                    continue;
                }
                List<String> names = new ArrayList<String>();
                java.io.File[] children = base.toFile().listFiles();
                if (children != null) {
                    for (java.io.File child : children) {
                        if (child.isDirectory()) {
                            names.add(child.getName());
                        }
                    }
                }
                Collections.sort(names);
                for (String name : names) {
                    if (Files.isRegularFile(base.resolve(name).resolve("deps-pom.xml"))) {
                        targets.add(new String[]{type, name});
                    }
                }
            }
        } else {
            for (String raw : spec.split(",")) {
                String name = raw.trim();
                if (name.isEmpty()) {
                    continue;
                }
                boolean found = false;
                for (String type : new String[]{"reader", "writer"}) {
                    if (Files.isDirectory(JobConfig.pluginDir(home, type, name))) {
                        targets.add(new String[]{type, name});
                        found = true;
                    }
                }
                if (!found) {
                    System.err.println("[Warn] 找不到插件：" + name);
                }
            }
        }
        if (targets.isEmpty()) {
            System.out.println("[DataX] 没有需要下载依赖的插件。");
            return true;
        }
        int ok = 0;
        int skipped = 0;
        List<String> failed = new ArrayList<String>();
        for (String[] target : targets) {
            Path dir = JobConfig.pluginDir(home, target[0], target[1]);
            if (!Files.isRegularFile(dir.resolve("deps-pom.xml"))) {
                System.out.println("[DataX] 插件 " + target[0] + "/" + target[1] + " 无第三方依赖，跳过。");
                skipped++;
                continue;
            }
            if (Deps.ensurePlugin(home, target[0], target[1])) {
                ok++;
            } else {
                failed.add(target[0] + "/" + target[1]);
            }
        }
        System.out.println("[DataX] warmup 完成：成功 " + ok + "，跳过 " + skipped
                + "，失败 " + failed.size() + "。");
        if (!failed.isEmpty()) {
            StringBuilder joined = new StringBuilder();
            for (String name : failed) {
                if (joined.length() > 0) {
                    joined.append(", ");
                }
                joined.append(name);
            }
            System.err.println("[Error] 以下插件依赖下载失败：" + joined);
            return false;
        }
        return true;
    }
}