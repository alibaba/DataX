package com.alibaba.datax.core.util.container;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * JarLoader 的 class path 顺序必须是确定的：{@code File.listFiles()} 的返回顺序由文件系统决定，
 * 不排序时同一份插件目录在不同机器（甚至同机不同解压顺序）上会得到不同的 jar 先后，
 * 含同名类的两个 jar 谁生效也随之漂移。这里用「同一布局、不同创建顺序」来模拟文件系统顺序差异。
 */
public class JarLoaderTest {

    @TempDir
    Path tempDir;

    @Test
    @DisplayName("同目录内 jar 按文件名升序，与创建顺序无关")
    public void jarsSortedByNameNotCreationOrder() throws Exception {
        Path plugin = newDir("plugin");
        // 故意逆序创建：ext4 等文件系统会按自己的顺序返回，而不是创建顺序
        touchJar(plugin, "zeta.jar");
        touchJar(plugin, "mid.jar");
        touchJar(plugin, "alpha.jar");

        assertEquals(Arrays.asList("alpha.jar", "mid.jar", "zeta.jar"), loadNames(plugin));
    }

    @Test
    @DisplayName("同一布局、不同创建顺序，class path 完全一致")
    public void sameLayoutDifferentCreationOrderGivesSameClasspath() throws Exception {
        Path first = newDir("first");
        touchJar(first, "plugin.jar");
        Path firstLibs = Files.createDirectory(first.resolve("libs"));
        touchJar(firstLibs, "oceanbase-client-2.4.11.jar");
        touchJar(firstLibs, "druid-1.0.15.jar");
        touchJar(firstLibs, "oceanbase-client-1.1.10.jar");

        Path second = newDir("second");
        Path secondLibs = Files.createDirectory(second.resolve("libs"));
        touchJar(secondLibs, "oceanbase-client-1.1.10.jar");
        touchJar(secondLibs, "oceanbase-client-2.4.11.jar");
        touchJar(secondLibs, "druid-1.0.15.jar");
        touchJar(second, "plugin.jar");

        assertEquals(loadNames(first), loadNames(second));
        assertEquals(Arrays.asList("plugin.jar", "druid-1.0.15.jar",
                "oceanbase-client-1.1.10.jar", "oceanbase-client-2.4.11.jar"), loadNames(first));
    }

    @Test
    @DisplayName("子目录按文件名深度优先遍历：本目录 jar 先于子目录")
    public void subDirectoriesVisitedInNameOrder() throws Exception {
        Path plugin = newDir("plugin");
        touchJar(plugin, "root.jar");
        Path zlibs = Files.createDirectory(plugin.resolve("zlibs"));
        Path alibs = Files.createDirectory(plugin.resolve("alibs"));
        Path nested = Files.createDirectory(alibs.resolve("nested"));
        touchJar(zlibs, "z.jar");
        touchJar(nested, "n.jar");
        touchJar(alibs, "a.jar");

        assertEquals(Arrays.asList("root.jar", "a.jar", "n.jar", "z.jar"), loadNames(plugin));
    }

    @Test
    @DisplayName("同名资源由字典序在前的 jar 提供（类查找走同一顺序）")
    public void duplicateEntryResolvedFromFirstJarInNameOrder() throws Exception {
        Path plugin = newDir("plugin");
        jarWithEntry(plugin, "oceanbase-client-2.4.11.jar", "dup/marker.txt", "2.4.11");
        jarWithEntry(plugin, "oceanbase-client-1.1.10.jar", "dup/marker.txt", "1.1.10");

        URLClassLoader loader = new JarLoader(new String[]{plugin.toString()});
        try {
            URL winner = loader.getResource("dup/marker.txt");
            assertNotNull(winner);
            assertTrue(winner.toString().contains("oceanbase-client-1.1.10.jar"), winner.toString());
            assertEquals("1.1.10", read(winner));

            List<String> order = new ArrayList<String>();
            Enumeration<URL> all = loader.getResources("dup/marker.txt");
            while (all.hasMoreElements()) {
                String url = all.nextElement().toString();
                order.add(url.contains("1.1.10") ? "1.1.10" : "2.4.11");
            }
            assertEquals(Arrays.asList("1.1.10", "2.4.11"), order);
        } finally {
            loader.close();
        }
    }

    @Test
    @DisplayName("同名类固定由字典序在前的 jar 加载：oceanbase-client 1.1.10 先于 2.4.11")
    public void duplicateClassLoadedFromFirstJarInNameOrder() throws Exception {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        assumeTrue(compiler != null, "需要 JDK（含 javac）才能构造同名类");

        Path plugin = newDir("plugin");
        // 两份 jar 里的 dup.Version 字节码不同，模拟 1.1.10 / 2.4.11 都带同一个 Driver 类
        jarWithCompiledClass(plugin, "oceanbase-client-2.4.11.jar", "2.4.11");
        jarWithCompiledClass(plugin, "oceanbase-client-1.1.10.jar", "1.1.10");

        URLClassLoader loader = new JarLoader(new String[]{plugin.toString()});
        try {
            Class<?> version = loader.loadClass("dup.Version");
            assertEquals("1.1.10", version.getMethod("value").invoke(null));
            String codeSource = version.getProtectionDomain().getCodeSource().getLocation().toString();
            assertTrue(codeSource.contains("oceanbase-client-1.1.10.jar"), codeSource);
        } finally {
            loader.close();
        }
    }

    @Test
    @DisplayName("排序用 String 自然序而非 locale Collator：大写文件名在前")
    public void sortUsesStringNaturalOrderNotCollator() throws Exception {
        Path plugin = newDir("plugin");
        touchJar(plugin, "a.jar");
        touchJar(plugin, "A.jar");
        touchJar(plugin, "B.jar");
        touchJar(plugin, "b.jar");

        assertEquals(Arrays.asList("A.jar", "B.jar", "a.jar", "b.jar"), loadNames(plugin));
    }

    @Test
    @DisplayName("只有 .jar 进入 class path：.candidate 与其他文件被忽略")
    public void onlyJarFilesCollected() throws Exception {
        Path plugin = newDir("plugin");
        Path extLibs = Files.createDirectory(plugin.resolve("ext_libs"));
        touchJar(extLibs, "mariadb-java-client-3.5.11.jar.candidate");
        Files.write(extLibs.resolve("readme.txt"), "x".getBytes(StandardCharsets.UTF_8));
        touchJar(plugin, "plugin.jar");

        assertEquals(Collections.singletonList("plugin.jar"), loadNames(plugin));
    }

    private Path newDir(String name) throws IOException {
        return Files.createDirectory(tempDir.resolve(name));
    }

    private void touchJar(Path dir, String name) throws IOException {
        Files.write(dir.resolve(name), new byte[0]);
    }

    private void jarWithEntry(Path dir, String jarName, String entryName, String content) throws IOException {
        OutputStream out = Files.newOutputStream(dir.resolve(jarName));
        try {
            JarOutputStream jar = new JarOutputStream(out);
            try {
                jar.putNextEntry(new JarEntry(entryName));
                jar.write(content.getBytes(StandardCharsets.UTF_8));
                jar.closeEntry();
            } finally {
                jar.close();
            }
        } finally {
            out.close();
        }
    }

    /** 编译一份 dup.Version（value() 返回 version），打成 dir/jarName。 */
    private void jarWithCompiledClass(Path dir, String jarName, String version) throws IOException {
        Path work = Files.createTempDirectory(tempDir, "compile-" + version);
        Path src = Files.createDirectory(work.resolve("src"));
        Path dupPkg = Files.createDirectory(src.resolve("dup"));
        Path source = dupPkg.resolve("Version.java");
        Files.write(source, ("package dup; public class Version { public static String value() { return \""
                + version + "\"; } }").getBytes(StandardCharsets.UTF_8));
        Path classes = Files.createDirectory(work.resolve("classes"));

        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        int rc = compiler.run(null, null, null, "-d", classes.toString(), source.toString());
        assertEquals(0, rc, "编译 dup.Version 失败");

        OutputStream out = Files.newOutputStream(dir.resolve(jarName));
        try {
            JarOutputStream jar = new JarOutputStream(out);
            try {
                jar.putNextEntry(new JarEntry("dup/Version.class"));
                Files.copy(classes.resolve("dup").resolve("Version.class"), jar);
                jar.closeEntry();
            } finally {
                jar.close();
            }
        } finally {
            out.close();
        }
    }

    /** JarLoader 的 class path 顺序（相对插件目录的文件名）。 */
    private List<String> loadNames(Path plugin) throws IOException {
        URLClassLoader loader = new JarLoader(new String[]{plugin.toString()});
        try {
            List<String> names = new ArrayList<String>();
            for (URL url : loader.getURLs()) {
                names.add(new File(url.getFile()).getName());
            }
            return names;
        } finally {
            loader.close();
        }
    }

    private String read(URL url) throws IOException {
        java.io.InputStream in = url.openStream();
        try {
            java.io.ByteArrayOutputStream buffer = new java.io.ByteArrayOutputStream();
            byte[] chunk = new byte[64];
            int n;
            while ((n = in.read(chunk)) != -1) {
                buffer.write(chunk, 0, n);
            }
            return new String(buffer.toByteArray(), StandardCharsets.UTF_8);
        } finally {
            in.close();
        }
    }
}