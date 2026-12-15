package com.alibaba.datax.common.util;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.jar.JarFile;
import java.util.jar.Manifest;

/**
 * 驱动版本可配（DriverLoader）的集成测试共享工具，框架无关（不依赖 JUnit），
 * 经 common 的 test-jar 提供给各插件模块的 Testcontainers 用例复用。
 *
 * <p>核心难点是<b>类加载器隔离</b>：测试 classpath 上自带默认驱动，若直接用普通
 * URLClassLoader（parent-first）加载，DBUtil 的 {@code Class.forName} 会经父加载器
 * 命中测试 classpath 上的默认驱动，从而掩盖 DriverLoader 的版本选择。本工具构造一个
 * <b>剔除所有驱动 jar（含 jsch）</b>、父加载器为扩展类加载器（不含应用类）的隔离加载器来复刻生产环境：
 * 驱动只能由 DriverLoader 在运行时从 {@code ext_libs/*.candidate} 追加进来。
 *
 * <p>JDBC 驱动用 {@link #connectWithDriver}；非 JDBC 依赖（jsch 等）用 {@link #openPlugin}
 * 打开版本作用域，从 {@link PluginVersionScope#loader()} 加载插件类并自行驱动。
 */
public final class DriverLoaderTestSupport {

    private DriverLoaderTestSupport() {
    }

    /**
     * 在隔离类加载器中按 driverVersion 选择驱动并建立真实 JDBC 连接。
     *
     * @param pluginName     插件名（不含类型后缀，如 "mysql"/"postgresql"）
     * @param type           "reader" / "writer"
     * @param defaultVersion plugin.json 的 defaultDriverVersion
     * @param versionJars    版本号 -&gt; 驱动 jar 文件或版本目录（全部放入 ext_libs 作为候选）
     * @param selectVersion  作业配置的 driverVersion；null 表示不配置、走默认
     * @param dbTypeEnum     DataBaseType 枚举名，如 "MySql"/"PostgreSQL"
     * @return 真实数据库连接（调用方负责断言 getDriverVersion 并关闭）
     */
    public static Connection connectWithDriver(String pluginName, String type, String defaultVersion,
                                               Map<String, File> versionJars, String selectVersion,
                                               String dbTypeEnum, String jdbcUrl, String username, String password)
            throws Exception {
        try (PluginVersionScope scope = openPlugin(pluginName, type, defaultVersion, versionJars, selectVersion)) {
            ClassLoader isolated = scope.loader();
            Class<?> dbtC = isolated.loadClass("com.alibaba.datax.plugin.rdbms.util.DataBaseType");
            @SuppressWarnings({"unchecked", "rawtypes"})
            Object dbType = Enum.valueOf((Class<? extends Enum>) dbtC.asSubclass(Enum.class), dbTypeEnum);

            Class<?> dbuC = isolated.loadClass("com.alibaba.datax.plugin.rdbms.util.DBUtil");
            Object conn = invoke(dbuC.getMethod("getConnection", dbtC, String.class, String.class, String.class),
                    null, dbType, jdbcUrl, username, password);
            return (Connection) conn;
        }
    }

    /**
     * 打开一个「插件版本作用域」：搭插件布局、把 datax.home 与 TCCL 设为隔离加载器，
     * 并完成 DriverLoader 的版本选择。调用方从 {@link PluginVersionScope#loader()} 加载
     * 插件类并驱动真实连接，{@link PluginVersionScope#close()} 恢复原 TCCL 与 datax.home。
     * 非 JDBC 依赖（jsch 等）的版本选择集成测试用本方法。
     */
    public static PluginVersionScope openPlugin(String pluginName, String type, String defaultVersion,
                                                Map<String, File> versionJars, String selectVersion)
            throws Exception {
        Path dataxHome = buildPluginLayout(pluginName, type, defaultVersion, versionJars);
        ClassLoader isolated = isolatedLoader();
        ClassLoader originalTccl = Thread.currentThread().getContextClassLoader();
        String originalHome = System.getProperty("datax.home");
        System.setProperty("datax.home", dataxHome.toAbsolutePath().toString());
        Thread.currentThread().setContextClassLoader(isolated);
        try {
            Class<?> confC = isolated.loadClass("com.alibaba.datax.common.util.Configuration");
            String jobJson = selectVersion == null ? "{}" : "{\"driverVersion\":\"" + selectVersion + "\"}";
            Object conf = confC.getMethod("from", String.class).invoke(null, jobJson);

            Class<?> dlC = isolated.loadClass("com.alibaba.datax.common.util.DriverLoader");
            invoke(dlC.getMethod("loadDriver", confC, String.class, String.class), null, conf, pluginName, type);
            return new PluginVersionScope(isolated, originalTccl, originalHome);
        } catch (Exception e) {
            Thread.currentThread().setContextClassLoader(originalTccl);
            restoreHome(originalHome);
            throw e;
        }
    }

    /** 版本作用域：持有隔离加载器，close 时恢复 TCCL 与 datax.home。 */
    public static final class PluginVersionScope implements AutoCloseable {
        private final ClassLoader loader;
        private final ClassLoader originalTccl;
        private final String originalHome;

        private PluginVersionScope(ClassLoader loader, ClassLoader originalTccl, String originalHome) {
            this.loader = loader;
            this.originalTccl = originalTccl;
            this.originalHome = originalHome;
        }

        public ClassLoader loader() {
            return loader;
        }

        @Override
        public void close() {
            Thread.currentThread().setContextClassLoader(originalTccl);
            restoreHome(originalHome);
        }
    }

    private static void restoreHome(String originalHome) {
        if (originalHome == null) {
            System.clearProperty("datax.home");
        } else {
            System.setProperty("datax.home", originalHome);
        }
    }

    /** 搭出 $datax.home/plugin/&lt;type&gt;/&lt;plugin&gt;&lt;type&gt;/{plugin.json, ext_libs/*.candidate}。
     * 版本值为目录时复刻版本目录布局：ext_libs/&lt;版本号&gt;/，递归拷贝全部内容。 */
    public static Path buildPluginLayout(String pluginName, String type, String defaultVersion,
                                         Map<String, File> versionJars) throws IOException {
        Path home = Files.createTempDirectory("dxdrv-home");
        Path pluginDir = home.resolve("plugin").resolve(type).resolve(pluginName + type);
        Path extLibs = pluginDir.resolve("ext_libs");
        Files.createDirectories(extLibs);
        String pluginJson = "{\"name\":\"" + pluginName + type + "\",\"defaultDriverVersion\":\"" + defaultVersion + "\"}";
        Files.write(pluginDir.resolve("plugin.json"), pluginJson.getBytes("UTF-8"));
        for (Map.Entry<String, File> e : versionJars.entrySet()) {
            File src = e.getValue();
            if (src == null || !src.exists()) {
                throw new IOException("驱动 jar/版本目录不存在: " + e.getKey() + " -> " + src);
            }
            if (src.isDirectory()) {
                // 版本目录布局：ext_libs/<版本号>/，主依赖 + 间接依赖全部随目录加载
                copyDir(src.toPath(), extLibs.resolve(e.getKey()));
            } else {
                // 以 .candidate 结尾，复刻发布包命名（避开 JarLoader 对 .jar 的全量扫描）
                String destName = src.getName();
                if (!destName.endsWith(".candidate")) {
                    destName = destName + ".candidate";
                }
                Files.copy(src.toPath(), extLibs.resolve(destName), StandardCopyOption.REPLACE_EXISTING);
            }
        }
        return home;
    }

    private static void copyDir(Path src, Path dest) throws IOException {
        Files.createDirectories(dest);
        try (java.util.stream.Stream<Path> walk = Files.walk(src)) {
            for (Path p : (Iterable<Path>) walk::iterator) {
                Path target = dest.resolve(src.relativize(p).toString());
                if (Files.isDirectory(p)) {
                    Files.createDirectories(target);
                } else {
                    Files.copy(p, target, StandardCopyOption.REPLACE_EXISTING);
                }
            }
        }
    }

    /**
     * 隔离类加载器：URL 为测试 classpath 剔除所有驱动 jar，父加载器为扩展类加载器（不含应用类与驱动）。
     */
    public static ClassLoader isolatedLoader() throws Exception {
        List<URL> kept = new ArrayList<URL>();
        for (URL url : testClasspath()) {
            String name = new File(url.toURI()).getName();
            // 剔除驱动 jar；同时剔除 surefire booter jar——URLClassLoader 会跟随 jar 的
            // manifest Class-Path，booter 的 Class-Path 列了完整测试 classpath（含默认驱动），
            // 会把被剔除的驱动又引回来。真实 classpath 条目已由 testClasspath() 展开单独加入。
            if (isDriverJar(name) || name.startsWith("surefirebooter")) {
                continue;
            }
            kept.add(url);
        }
        ClassLoader extParent = ClassLoader.getSystemClassLoader().getParent();
        return new URLClassLoader(kept.toArray(new URL[0]), extParent);
    }

    /**
     * 定位驱动 jar 文件。优先从构建期 dependency:copy 产出的 {@code target/ext_libs} 递归查找
     * （含版本子目录，如 2.28.9/）：同一 groupId:artifactId 的多版本无法同时作为 test 依赖
     * （Maven 仲裁只留一个），故多版本驱动统一由 copy 产出。文件名子串匹配（如 "mysql-connector-j-8.0.33"）。
     */
    public static File findJar(String nameSubstring) throws Exception {
        File extLibs = new File(System.getProperty("user.dir"), "target/ext_libs");
        File found = findRecursively(extLibs, nameSubstring);
        if (found != null) {
            return found;
        }
        for (URL url : testClasspath()) {
            File f = new File(url.toURI());
            if (f.isFile() && f.getName().contains(nameSubstring)) {
                return f;
            }
        }
        throw new IllegalStateException("找不到驱动 jar: " + nameSubstring
                + "（确认 dependency:copy 已产出 target/ext_libs）");
    }

    private static File findRecursively(File dir, String nameSubstring) {
        File[] children = dir.listFiles();
        if (children == null) {
            return null;
        }
        java.util.Arrays.sort(children);
        for (File f : children) {
            if (f.isFile() && f.getName().contains(nameSubstring)) {
                return f;
            }
            if (f.isDirectory()) {
                File found = findRecursively(f, nameSubstring);
                if (found != null) {
                    return found;
                }
            }
        }
        return null;
    }

    private static boolean isDriverJar(String name) {
        return name.contains("mysql-connector")
                || name.contains("mariadb-java-client")
                || name.contains("ojdbc")
                || name.contains("postgresql-42")
                || name.contains("polardbo-for-cdc")
                || name.contains("opengauss-jdbc")
                || name.contains("kingbase8")
                || name.contains("mssql-jdbc")
                || name.contains("sqljdbc")
                // jsch（ftpreader/ftpwriter 的 provided 依赖会进测试 classpath）：
                // mwiede 与 jcraft 类名完全相同，必须剔除后由 DriverLoader 按版本追加
                || name.contains("jsch");
    }

    /**
     * 稳健地取得测试 classpath 的全部 URL：JDK8 系统类加载器是 URLClassLoader；
     * surefire 默认用 manifest-only booter jar，需展开其 Class-Path 才是真实 classpath。
     */
    public static URL[] testClasspath() throws Exception {
        ClassLoader sys = ClassLoader.getSystemClassLoader();
        URL[] urls = ((URLClassLoader) sys).getURLs();
        List<URL> out = new ArrayList<URL>();
        for (URL u : urls) {
            addCanonical(out, u);
            File f = new File(u.toURI());
            if (f.isFile() && f.getName().endsWith(".jar")) {
                JarFile jf = null;
                try {
                    jf = new JarFile(f);
                    Manifest mf = jf.getManifest();
                    if (mf != null) {
                        String cp = mf.getMainAttributes().getValue("Class-Path");
                        if (cp != null) {
                            for (String entry : cp.split("\\s+")) {
                                if (entry.isEmpty()) {
                                    continue;
                                }
                                addCanonical(out, entry.contains("://") ? new URL(entry)
                                        : new File(f.getParentFile(), entry).toURI().toURL());
                            }
                        }
                    }
                } finally {
                    if (jf != null) {
                        jf.close();
                    }
                }
            }
        }
        return out.toArray(new URL[0]);
    }

    /** 规范化为绝对路径（解析 surefire booter manifest 里的 "../" 相对条目），避免 URLClassLoader 打不开。 */
    private static void addCanonical(List<URL> out, URL u) {
        try {
            File f = new File(u.toURI()).getCanonicalFile();
            out.add(f.toURI().toURL());
        } catch (Exception e) {
            out.add(u);
        }
    }

    private static Object invoke(java.lang.reflect.Method m, Object target, Object... args) throws Exception {
        try {
            return m.invoke(target, args);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw e;
        }
    }

    /** 便捷构造 版本号-&gt;jar 的有序映射。 */
    public static Map<String, File> versions(Object... pairs) {
        Map<String, File> map = new LinkedHashMap<String, File>();
        for (int i = 0; i < pairs.length; i += 2) {
            map.put((String) pairs[i], (File) pairs[i + 1]);
        }
        return map;
    }
}