package com.alibaba.datax.core.util.container;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.core.util.FrameworkErrorCode;
import org.apache.commons.lang.StringUtils;
import org.apache.commons.lang.Validate;

import java.io.File;
import java.io.FileFilter;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

/**
 * 提供Jar隔离的加载机制，会把传入的路径、及其子路径、以及路径中的jar文件加入到class path。
 *
 * <p>加载顺序是确定的：目录按文件名深度优先遍历，同一目录内的 jar 按文件名（{@link String}
 * 自然序，与 locale、文件系统无关）升序。{@code File.listFiles()} 的返回顺序由文件系统决定
 * （ext4 是文件名哈希序，XFS/APFS/NTFS 各不相同，同一台机器上解压顺序不同也可能不同），
 * 不排序会让 class path 里 jar 的先后随机器漂移；当两个 jar 含同名类时（例如
 * oceanbasev10reader/libs 下的 oceanbase-client-1.1.10.jar 与 oceanbase-client-2.4.11.jar
 * 都带 com.alipay.oceanbase.jdbc.Driver），到底由谁提供该类也随之不确定。
 * 排序后同名类固定由字典序在前的 jar 提供。
 */
public class JarLoader extends URLClassLoader{
    public JarLoader(String[] paths) {
        this(paths, JarLoader.class.getClassLoader());
    }

    public JarLoader(String[] paths, ClassLoader parent) {
        super(getURLs(paths), parent);
    }

    private static URL[] getURLs(String[] paths) {
        Validate.isTrue(null != paths && 0 != paths.length,
                "jar包路径不能为空.");

        List<String> dirs = new ArrayList<String>();
        for (String path : paths) {
            dirs.add(path);
            JarLoader.collectDirs(path, dirs);
        }

        List<URL> urls = new ArrayList<URL>();
        for (String path : dirs) {
            urls.addAll(doGetURLs(path));
        }

        return urls.toArray(new URL[0]);
    }

    private static void collectDirs(String path, List<String> collector) {
        if (null == path || StringUtils.isBlank(path)) {
            return;
        }

        File current = new File(path);
        if (!current.exists() || !current.isDirectory()) {
            return;
        }

        File[] children = current.listFiles();
        if (children == null) {
            return;
        }

        // 目录遍历顺序同样要固定：它决定各目录的 jar 在 class path 中的先后段。
        Arrays.sort(children, Comparator.comparing(File::getName));
        for (File child : children) {
            if (!child.isDirectory()) {
                continue;
            }

            collector.add(child.getAbsolutePath());
            collectDirs(child.getAbsolutePath(), collector);
        }
    }

    private static List<URL> doGetURLs(final String path) {
        Validate.isTrue(!StringUtils.isBlank(path), "jar包路径不能为空.");

        File jarPath = new File(path);

        Validate.isTrue(jarPath.exists() && jarPath.isDirectory(),
                "jar包路径必须存在且为目录.");

		/* set filter */
        FileFilter jarFilter = new FileFilter() {
            @Override
            public boolean accept(File pathname) {
                return pathname.getName().endsWith(".jar");
            }
        };

		/* iterate all jar */
        File[] allJars = new File(path).listFiles(jarFilter);
        if (allJars == null) {
            // 目录存在但读不出来（权限/IO 错误）：明确报错，而不是让下面的 allJars.length 抛 NPE。
            throw DataXException.asDataXException(
                    FrameworkErrorCode.PLUGIN_INIT_ERROR,
                    "读取插件目录失败: " + path);
        }

        // 按文件名排序，保证同名类总是由字典序在前的 jar 提供，不受文件系统返回顺序影响。
        Arrays.sort(allJars, Comparator.comparing(File::getName));
        List<URL> jarURLs = new ArrayList<URL>(allJars.length);

        for (int i = 0; i < allJars.length; i++) {
            try {
                jarURLs.add(allJars[i].toURI().toURL());
            } catch (Exception e) {
                throw DataXException.asDataXException(
                        FrameworkErrorCode.PLUGIN_INIT_ERROR,
                        "系统加载jar包出错", e);
            }
        }

        return jarURLs;
    }
}
