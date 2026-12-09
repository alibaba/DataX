package com.alibaba.datax.common.util;

import java.io.File;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

import com.alibaba.datax.common.constant.PluginType;
import com.alibaba.datax.common.exception.CommonErrorCode;
import com.alibaba.datax.common.exception.DataXException;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 通用的「依赖版本可配」加载器（不限于 RDBMS 驱动，jsch 等第三方库同样适用）。
 *
 * <p>从插件安装目录下的 {@code ext_libs/} 中，按作业配置选择对应版本的 jar（或一个版本目录），
 * 追加到当前线程的插件类加载器（{@code JarLoader}，它是 {@link URLClassLoader} 的子类）。
 * 这样同一个插件可以携带多个版本的依赖，运行时按需选用，而不必把依赖固定打进 {@code libs/}。
 *
 * <p>版本选择优先级（高到低）：
 * <ol>
 *   <li>作业配置 {@code driverVersion}：直接指定版本；</li>
 *   <li>plugin.json 的 {@code defaultDriverVersion}：默认版本。</li>
 * </ol>
 *
 * <p><b>两种 ext_libs 布局：</b>
 * <ul>
 *   <li>单文件：{@code ext_libs/<artifact>-<version>.jar.candidate}，适合自包含的依赖；</li>
 *   <li>版本目录：{@code ext_libs/<version>/}（目录名含版本号），目录下放该版本的<b>全部</b> jar
 *       （主依赖 + 间接依赖），适合有传递依赖的库。匹配到目录时递归加载其中所有 jar。</li>
 * </ul>
 *
 * <p><b>关于 {@code .candidate} 后缀：</b>框架的 {@code JarLoader} 在插件初始化时会递归扫描
 * 插件目录下所有子目录，并把文件名以 {@code .jar} 结尾的文件全部加入 classpath。若多版本依赖
 * 以 {@code .jar} 结尾放在 {@code ext_libs/}，会在初始化时被全量加载，版本选择失效且互相冲突。
 * 因此发布包里依赖文件统一以 {@code .jar.candidate} 结尾（不以 {@code .jar} 结尾，绕开扫描），
 * 由本类在运行时按选中版本显式加载。{@link URLClassLoader#addURL(URL)} 不看扩展名，
 * 非 {@code /} 结尾的 URL 一律按 jar 打开，故 {@code .candidate} 文件可正常加载。
 *
 * <p>本类只负责把选中 jar 追加进 classpath；具体类（如 JDBC 驱动）的初始化/注册由使用方完成
 * （例如 {@code DBUtil.connect} 中的 {@code Class.forName}）。
 */
public class DriverLoader {

    private static final Logger LOG = LoggerFactory.getLogger(DriverLoader.class);

    public static final String KEY_DRIVER_VERSION = "driverVersion";
    public static final String KEY_DEFAULT_DRIVER_VERSION = "defaultDriverVersion";

    private static final String EXT_LIBS_DIR = "ext_libs";
    /** 与 JarLoader 的 ".jar" 过滤错开，避免插件初始化时被全量加载。 */
    public static final String CANDIDATE_SUFFIX = ".candidate";

    private DriverLoader() {
    }

    /**
     * @param jobConfiguration 作业（插件）配置，可含 driverVersion
     * @param plugin           插件名，可带或不带类型后缀（"mysql" 或 "mysqlreader"）
     * @param type             插件类型字符串，"reader" / "writer"（忽略大小写）
     */
    public static void loadDriver(Configuration jobConfiguration, String plugin, String type) {
        loadDriver(jobConfiguration, plugin, parsePluginType(type));
    }

    public static void loadDriver(Configuration jobConfiguration, String plugin, PluginType type) {
        String pluginPath = getPluginPath(plugin, type);
        File extLibs = new File(pluginPath, EXT_LIBS_DIR);
        if (!extLibs.exists() || !extLibs.isDirectory()) {
            // ext_libs 缺失时优雅跳过（在读 plugin.json 之前）：依赖应由使用方自行置于 classpath
            // （如 libs/ 或测试 classpath）。这使本特性对未提供 ext_libs 的调用方（单元测试、旧插件布局）非破坏性。
            LOG.debug("ext_libs not found at {}, skip driver version selection (fallback to classpath driver)",
                    extLibs.getAbsolutePath());
            return;
        }

        Configuration pluginConfig = Configuration.from(new File(pluginPath, "plugin.json"));
        // 兼容 plugin.json 按 reader/writer 嵌套的写法；开源版多为平铺，nested 为 null 时保持平铺。
        Configuration nested = pluginConfig.getConfiguration(type.toString());
        if (nested != null) {
            pluginConfig = nested;
        }

        String driverVersion = resolveDriverVersion(jobConfiguration, pluginConfig);

        File matched = matchEntry(extLibs, driverVersion);
        if (matched == null) {
            throw DataXException.asDataXException(CommonErrorCode.DRIVER_LOAD_ERROR,
                    String.format("在 %s 下找不到版本 [%s] 对应的依赖。请确认 driverVersion 配置正确，"
                            + "或往 ext_libs 目录补充对应版本（单文件名需含版本号且以 .candidate 结尾，"
                            + "或以版本号为目录名放置该版本全部 jar）。",
                            extLibs.getAbsolutePath(), driverVersion));
        }

        if (matched.isDirectory()) {
            // 版本目录：递归加载目录下全部 jar（主依赖 + 间接依赖），按路径排序保证加载顺序确定。
            LOG.info("load jars from version directory: {}", matched.getAbsolutePath());
            List<File> jars = new ArrayList<File>();
            collectDriverFiles(matched, jars);
            jars.sort(Comparator.comparing(File::getAbsolutePath));
            for (File jar : jars) {
                doLoadDriver(jar.getAbsolutePath());
            }
        } else {
            doLoadDriver(matched.getAbsolutePath());
        }
    }

    /**
     * 解析最终使用的版本，优先级：driverVersion &gt; defaultDriverVersion。
     */
    static String resolveDriverVersion(Configuration jobConfiguration, Configuration pluginConfig) {
        String driverVersion = jobConfiguration.getString(KEY_DRIVER_VERSION);
        if (StringUtils.isBlank(driverVersion)) {
            driverVersion = pluginConfig.getString(KEY_DEFAULT_DRIVER_VERSION);
        }
        if (StringUtils.isBlank(driverVersion)) {
            throw DataXException.asDataXException(CommonErrorCode.CONFIG_ERROR,
                    "未能确定依赖版本：请在作业配置中指定 driverVersion，或在 plugin.json 中配置 defaultDriverVersion。");
        }
        return driverVersion;
    }

    /**
     * 在 ext_libs 下找文件名包含版本号的条目（文件或子目录）。按文件名排序后取第一个匹配，保证确定性。
     */
    static File matchEntry(File extLibs, String driverVersion) {
        File[] children = extLibs.listFiles();
        if (children == null) {
            return null;
        }
        Arrays.sort(children, Comparator.comparing(File::getName));
        for (File child : children) {
            if (StringUtils.contains(child.getName(), driverVersion)) {
                return child;
            }
        }
        return null;
    }

    /** 递归收集目录下所有可加载的依赖文件（.jar 或 .candidate）。 */
    private static void collectDriverFiles(File dir, List<File> out) {
        File[] children = dir.listFiles();
        if (children == null) {
            return;
        }
        for (File child : children) {
            if (child.isDirectory()) {
                collectDriverFiles(child, out);
            } else if (isLoadableDriverFile(child.getName())) {
                out.add(child);
            }
        }
    }

    private static boolean isLoadableDriverFile(String name) {
        return StringUtils.endsWith(name, ".jar") || StringUtils.endsWith(name, CANDIDATE_SUFFIX);
    }

    /**
     * 插件安装目录：{@code $datax.home/plugin/<type>/<plugin><type>}。
     * 与框架插件目录约定一致，不依赖 core 的 LoadUtil。
     */
    static String getPluginPath(String plugin, PluginType type) {
        String pluginName = StringUtils.endsWith(plugin, type.toString()) ? plugin : plugin + type;
        return String.join(File.separator,
                System.getProperty("datax.home"), "plugin", type.toString(), pluginName);
    }

    private static PluginType parsePluginType(String type) {
        return Arrays.stream(PluginType.values())
                .filter(pt -> StringUtils.equalsIgnoreCase(type, pt.toString()))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown PluginType: " + type));
    }

    /**
     * 把指定 jar 追加到当前线程上下文类加载器（插件 JarLoader）。
     */
    public static void doLoadDriver(String path) {
        try {
            File jarFile = new File(path);
            URL url = jarFile.toURI().toURL();
            ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
            if (!(contextClassLoader instanceof URLClassLoader)) {
                throw DataXException.asDataXException(CommonErrorCode.DRIVER_LOAD_ERROR,
                        String.format("当前线程上下文类加载器 [%s] 不是 URLClassLoader，无法追加 jar。",
                                contextClassLoader));
            }
            URLClassLoader urlLoader = (URLClassLoader) contextClassLoader;
            Method addURL = URLClassLoader.class.getDeclaredMethod("addURL", URL.class);
            addURL.setAccessible(true);
            addURL.invoke(urlLoader, url);
            LOG.info("load jar: {}", path);
        } catch (DataXException e) {
            throw e;
        } catch (Exception e) {
            throw DataXException.asDataXException(CommonErrorCode.DRIVER_LOAD_ERROR,
                    String.format("加载 jar [%s] 失败。", path), e);
        }
    }
}