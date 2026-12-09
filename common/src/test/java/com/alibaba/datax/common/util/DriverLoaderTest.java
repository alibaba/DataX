package com.alibaba.datax.common.util;

import java.io.File;
import java.io.FileOutputStream;
import java.io.FileWriter;
import java.io.Writer;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;

import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * 通用 DriverLoader 单元测试（位于 common，适用于 RDBMS 驱动与非 RDBMS 依赖）。
 *
 * <p>不依赖 PowerMock：在临时目录里搭出真实的 {@code $datax.home/plugin/reader/fakereader}
 * 布局（plugin.json + ext_libs），用运行时编译生成的假依赖 jar 验证版本选择与加载。
 * 当前线程上下文类加载器设为 {@link URLClassLoader}，模拟框架的插件 JarLoader。
 */
@DisplayName("通用 DriverLoader 单元测试")
public class DriverLoaderTest {

    private File dataxHome;
    private File pluginDir;
    private File extLibs;
    private ClassLoader originalCl;
    private URLClassLoader pluginCl;

    @BeforeEach
    public void setUp() throws Exception {
        dataxHome = Files.createTempDirectory("datax-home").toFile();
        System.setProperty("datax.home", dataxHome.getAbsolutePath());
        pluginDir = new File(dataxHome, "plugin/reader/fakereader");
        Assertions.assertTrue(pluginDir.mkdirs());
        extLibs = new File(pluginDir, "ext_libs");
        Assertions.assertTrue(extLibs.mkdirs());

        originalCl = Thread.currentThread().getContextClassLoader();
        pluginCl = new URLClassLoader(new URL[0], getClass().getClassLoader());
        Thread.currentThread().setContextClassLoader(pluginCl);
    }

    @AfterEach
    public void tearDown() {
        Thread.currentThread().setContextClassLoader(originalCl);
        System.clearProperty("datax.home");
        deleteRecursively(dataxHome);
    }

    @Test
    @DisplayName("driverVersion 显式指定优先")
    public void explicitDriverVersionWins() throws Exception {
        buildClassJar(new File(extLibs, "fake-1.0.jar.candidate"), "FakeDriver", "1.0");
        buildClassJar(new File(extLibs, "fake-2.0.jar.candidate"), "FakeDriver", "2.0");
        writePluginJson("1.0");

        DriverLoader.loadDriver(Configuration.from("{\"driverVersion\":\"2.0\"}"), "fake", "reader");
        assertLoadedVersion("2.0");
    }

    @Test
    @DisplayName("未配置时回退 defaultDriverVersion")
    public void defaultDriverVersionFallback() throws Exception {
        buildClassJar(new File(extLibs, "fake-1.0.jar.candidate"), "FakeDriver", "1.0");
        buildClassJar(new File(extLibs, "fake-2.0.jar.candidate"), "FakeDriver", "2.0");
        writePluginJson("1.0");

        DriverLoader.loadDriver(Configuration.from("{}"), "fake", "reader");
        assertLoadedVersion("1.0");
    }

    @Test
    @DisplayName("版本目录：加载单个 jar")
    public void loadFromVersionSubDirectory() throws Exception {
        File versionDir = new File(extLibs, "3.0");
        Assertions.assertTrue(versionDir.mkdirs());
        buildClassJar(new File(versionDir, "fake-3.0.jar.candidate"), "FakeDriver", "3.0");
        writePluginJson("3.0");

        DriverLoader.loadDriver(Configuration.from("{}"), "fake", "reader");
        assertLoadedVersion("3.0");
    }

    @Test
    @DisplayName("版本目录：主依赖 + 间接依赖全部加载")
    public void loadFromVersionDirectoryWithTransitiveDeps() throws Exception {
        File versionDir = new File(extLibs, "9.9");
        Assertions.assertTrue(versionDir.mkdirs());
        // 主依赖
        buildClassJar(new File(versionDir, "fake-9.9.jar.candidate"), "FakeDriver", "9.9");
        // 间接依赖（同一版本目录下的另一个 jar）
        buildClassJar(new File(versionDir, "fake-dep-9.9.jar.candidate"), "Dep", "9.9-dep");
        writePluginJson("9.9");

        DriverLoader.loadDriver(Configuration.from("{}"), "fake", "reader");
        assertLoadedVersion("9.9");
        // 间接依赖也应被加载
        Class<?> dep = Class.forName("fake.Dep", true, Thread.currentThread().getContextClassLoader());
        Assertions.assertEquals("9.9-dep", dep.getField("VERSION").get(null));
    }

    @Test
    @DisplayName("插件名带类型后缀也可识别")
    public void pluginNameWithTypeSuffixAlsoWorks() throws Exception {
        buildClassJar(new File(extLibs, "fake-1.0.jar.candidate"), "FakeDriver", "1.0");
        writePluginJson("1.0");

        DriverLoader.loadDriver(Configuration.from("{}"), "fakereader", "reader");
        assertLoadedVersion("1.0");
    }

    @Test
    @DisplayName("ext_libs 缺失抛 DRIVER_LOAD_ERROR")
    public void missingExtLibsDirThrows() throws Exception {
        writePluginJson("1.0");
        Assertions.assertTrue(deleteRecursively(extLibs));

        DataXException ex = Assertions.assertThrows(DataXException.class,
                () -> DriverLoader.loadDriver(Configuration.from("{\"driverVersion\":\"1.0\"}"), "fake", "reader"));
        Assertions.assertEquals(CommonErrorCode.DRIVER_LOAD_ERROR.getCode(), ex.getErrorCode().getCode());
    }

    @Test
    @DisplayName("版本无匹配抛 DRIVER_LOAD_ERROR")
    public void versionNotFoundThrows() throws Exception {
        buildClassJar(new File(extLibs, "fake-1.0.jar.candidate"), "FakeDriver", "1.0");
        writePluginJson("1.0");

        DataXException ex = Assertions.assertThrows(DataXException.class,
                () -> DriverLoader.loadDriver(Configuration.from("{\"driverVersion\":\"9.9\"}"), "fake", "reader"));
        Assertions.assertEquals(CommonErrorCode.DRIVER_LOAD_ERROR.getCode(), ex.getErrorCode().getCode());
    }

    @Test
    @DisplayName("无任何版本配置抛 CONFIG_ERROR")
    public void noVersionConfiguredThrows() throws Exception {
        buildClassJar(new File(extLibs, "fake-1.0.jar.candidate"), "FakeDriver", "1.0");
        writePluginJson(null);

        DataXException ex = Assertions.assertThrows(DataXException.class,
                () -> DriverLoader.loadDriver(Configuration.from("{}"), "fake", "reader"));
        Assertions.assertEquals(CommonErrorCode.CONFIG_ERROR.getCode(), ex.getErrorCode().getCode());
    }

    @Test
    @DisplayName(".candidate 后缀不以 .jar 结尾（避开 JarLoader 全量扫描）")
    public void candidateSuffixAvoidsJarLoaderScan() {
        Assertions.assertFalse("fake-1.0.jar.candidate".endsWith(".jar"));
        Assertions.assertTrue("fake-1.0.jar.candidate".endsWith(DriverLoader.CANDIDATE_SUFFIX));
    }

    // ---------- helpers ----------

    private void assertLoadedVersion(String expected) throws Exception {
        Class<?> clazz = Class.forName("fake.FakeDriver", true, Thread.currentThread().getContextClassLoader());
        Assertions.assertEquals(expected, clazz.getField("VERSION").get(null));
    }

    private void writePluginJson(String defaultVersion) throws Exception {
        StringBuilder sb = new StringBuilder("{\"name\":\"fakereader\",\"class\":\"fake.Plugin\"");
        if (defaultVersion != null) {
            sb.append(",\"defaultDriverVersion\":\"").append(defaultVersion).append('"');
        }
        sb.append('}');
        Files.write(new File(pluginDir, "plugin.json").toPath(), sb.toString().getBytes(StandardCharsets.UTF_8));
    }

    /** 运行时编译一个带 VERSION 常量的假依赖类并打成 jar。 */
    private static void buildClassJar(File jarFile, String simpleName, String version) throws Exception {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        Assertions.assertNotNull(compiler, "需要 JDK（含编译器）才能生成测试 jar");

        File srcDir = Files.createTempDirectory("drv-src").toFile();
        File outDir = Files.createTempDirectory("drv-classes").toFile();
        try {
            File pkgDir = new File(srcDir, "fake");
            Assertions.assertTrue(pkgDir.mkdirs());
            File src = new File(pkgDir, simpleName + ".java");
            try (Writer w = new FileWriter(src)) {
                w.write("package fake; public class " + simpleName
                        + " { public static final String VERSION = \"" + version + "\"; }");
            }
            try (StandardJavaFileManager fm = compiler.getStandardFileManager(null, null, null)) {
                Iterable<? extends JavaFileObject> units = fm.getJavaFileObjects(src);
                List<String> opts = Arrays.asList("-d", outDir.getAbsolutePath());
                Boolean ok = compiler.getTask(null, fm, null, opts, null, units).call();
                Assertions.assertTrue(ok, "测试类编译失败");
            }
            File classFile = new File(outDir, "fake/" + simpleName + ".class");
            try (JarOutputStream jos = new JarOutputStream(new FileOutputStream(jarFile))) {
                jos.putNextEntry(new JarEntry("fake/" + simpleName + ".class"));
                Files.copy(classFile.toPath(), jos);
                jos.closeEntry();
            }
        } finally {
            deleteRecursively(srcDir);
            deleteRecursively(outDir);
        }
    }

    private static boolean deleteRecursively(File file) {
        if (file == null || !file.exists()) {
            return true;
        }
        File[] children = file.listFiles();
        if (children != null) {
            for (File child : children) {
                deleteRecursively(child);
            }
        }
        return file.delete();
    }
}